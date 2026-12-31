//! Contract and concurrency stress tests for `MemoryManager` (`docs/zh/design/runtime.md` §4 & §8 #3, #4).

use std::alloc::Layout;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Barrier, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use brew_common::{ErrorKind, QueryId};
use brew_runtime::current_thread::{CurrentThread, ThreadStatus};
use brew_runtime::{
    AllocationPriority, Allocator, Arena, DEFAULT_THREAD_LOCAL_SLAB_BYTES, MemoryManager,
    MemoryManagerConfig, MemoryPool, MemoryPressure, MemoryReservation, ReclaimRequest,
    SoftReclaimHook, SoftReclaimStage, SpillHandle, WorkerPool, WorkerPoolConfig,
    current_thread_slab_cached_bytes,
};

fn test_manager(limit_bytes: usize, slab_bytes: usize) -> Arc<MemoryManager> {
    MemoryManager::new(
        MemoryManagerConfig {
            limit_bytes: brew_common::ByteSize::from_bytes((limit_bytes) as u64),
            thread_slab_bytes: brew_common::ByteSize::from_bytes((slab_bytes) as u64),
            default_query_limit_bytes: brew_common::ByteSize::from_bytes((limit_bytes) as u64),
            reclaim_timeout_ms: 500,
            ..Default::default()
        },
        usize::MAX,
    )
    .expect("valid test MemoryManagerConfig")
}

#[test]
fn three_level_budget_tree_rollup_and_raii_drop() {
    let mm = test_manager(10 * 1024 * 1024, DEFAULT_THREAD_LOCAL_SLAB_BYTES);
    let query_pool = mm.pool_tracker(MemoryPool::Queries);
    let buffer_pool = mm.pool_tracker(MemoryPool::BufferManager);
    query_pool.set_limit_bytes(4 * 1024 * 1024).unwrap();

    let q1 = mm
        .create_query_tracker(QueryId::new_v7(), Some(2 * 1024 * 1024))
        .unwrap();
    let q2 = mm
        .create_query_tracker(QueryId::new_v7(), Some(3 * 1024 * 1024))
        .unwrap();

    {
        // Large allocations (> 256 KiB) go straight to global accounting for exact rollup assertions.
        let mut r1 = q1.reserve(1024 * 1024).unwrap();
        let mut r2 = q2.reserve(2 * 1024 * 1024).unwrap();
        let r_buf = buffer_pool.reserve(512 * 1024).unwrap();

        assert_eq!(q1.reserved_bytes(), 1024 * 1024);
        assert_eq!(q2.reserved_bytes(), 2 * 1024 * 1024);
        assert_eq!(query_pool.reserved_bytes(), 3 * 1024 * 1024);
        assert_eq!(buffer_pool.reserved_bytes(), 512 * 1024);
        assert_eq!(
            mm.root_tracker().reserved_bytes(),
            3 * 1024 * 1024 + 512 * 1024
        );

        // Exceeding QueryPool cap (4 MiB) must fail without modifying any ledger.
        let err = r2.try_grow(1536 * 1024).unwrap_err();
        assert_eq!(err.kind(), ErrorKind::ResourceExhausted);
        assert_eq!(err.sqlstate(), "53200");
        assert_eq!(q2.reserved_bytes(), 2 * 1024 * 1024);

        // Exceeding query tracker cap (2 MiB) must fail and attach QueryId metadata.
        let err = r1.try_grow(1536 * 1024).unwrap_err();
        assert_eq!(err.kind(), ErrorKind::ResourceExhausted);
        assert_eq!(err.sqlstate(), "53200");
        assert!(err.metadata().query_id.is_some());

        r1.shrink(512 * 1024);
        assert_eq!(r1.reserved_bytes(), 512 * 1024);
        assert_eq!(q1.reserved_bytes(), 512 * 1024);

        r2.release();
        assert_eq!(r2.reserved_bytes(), 0);
        assert_eq!(q2.reserved_bytes(), 0);

        drop(r_buf);
        assert_eq!(buffer_pool.reserved_bytes(), 0);
    }

    brew_runtime::flush_current_thread_slab();
    assert_eq!(q1.reserved_bytes(), 0);
    assert_eq!(q2.reserved_bytes(), 0);
    assert_eq!(query_pool.reserved_bytes(), 0);
    assert_eq!(buffer_pool.reserved_bytes(), 0);
    assert_eq!(mm.root_tracker().reserved_bytes(), 0);
}

#[test]
fn thread_local_slab_avoids_global_cas_and_flushes_cleanly_across_threads() {
    let mm = test_manager(128 * 1024 * 1024, DEFAULT_THREAD_LOCAL_SLAB_BYTES);
    let q = mm
        .create_query_tracker(QueryId::new_v7(), Some(64 * 1024 * 1024))
        .unwrap();

    // 1. Single-thread proof: 10,000 small grow/shrink cycles hit the 512 KiB ThreadLocalSlab
    //    with drastically fewer global CAS ops than 20,000.
    brew_runtime::flush_current_thread_slab();
    let cas_before = mm.metrics_snapshot().root_updates_total;
    {
        let mut res = q.empty_reservation(AllocationPriority::Normal);
        for _ in 0..10_000 {
            res.try_grow(4096).unwrap();
            res.shrink(4096);
        }
    }
    let cas_after = mm.metrics_snapshot().root_updates_total;
    let cas_delta = cas_after - cas_before;
    assert!(
        cas_delta <= 16,
        "ThreadLocalSlab should absorb 20,000 small ops with <= 16 global CAS ops, got {cas_delta}"
    );
    assert!(
        current_thread_slab_cached_bytes() > 0,
        "slab should hold pre-borrowed bytes before explicit flush"
    );

    brew_runtime::flush_current_thread_slab();
    assert_eq!(current_thread_slab_cached_bytes(), 0);
    assert_eq!(q.reserved_bytes(), 0);
    assert_eq!(mm.root_tracker().reserved_bytes(), 0);

    // 2. Multi-threaded high-frequency stress across multiple query trackers:
    //    thread-exit Drop of ThreadLocalSlab must return 100% of bytes to zero drift.
    let queries: Vec<_> = (0..4)
        .map(|_| {
            mm.create_query_tracker(QueryId::new_v7(), Some(32 * 1024 * 1024))
                .unwrap()
        })
        .collect();

    let barrier = Arc::new(Barrier::new(8));
    let mut joins = Vec::new();
    for tid in 0..8usize {
        let qs = queries.clone();
        let b = Arc::clone(&barrier);
        joins.push(thread::spawn(move || {
            b.wait();
            for step in 0..2_000usize {
                let target = &qs[(tid + step) % qs.len()];
                let mut r1 = target.reserve(1024 + (step % 7) * 512).unwrap();
                r1.try_grow(2048).unwrap();
                r1.shrink(1024);
                // Intentionally drop without calling explicit flush; thread exit must flush.
            }
        }));
    }
    for j in joins {
        j.join().unwrap();
    }

    for qb in &queries {
        assert_eq!(
            qb.reserved_bytes(),
            0,
            "query budget leaked bytes after thread exit"
        );
    }
    assert_eq!(
        mm.root_tracker().reserved_bytes(),
        0,
        "engine ledger leaked bytes after threads exited"
    );

    // 3. WorkerPool integration: WorkerLease::drop flushes ThreadLocalSlab deterministically
    //    without waiting for OS worker threads to exit.
    let pool = WorkerPool::new(WorkerPoolConfig {
        threads: 4,
        ..WorkerPoolConfig::default()
    })
    .unwrap();
    let done = Arc::new(AtomicUsize::new(0));
    for i in 0..64usize {
        let qb = Arc::clone(&queries[i % queries.len()]);
        let done_ref = Arc::clone(&done);
        pool.submit_fn(
            QueryId::new_v7(),
            brew_runtime::TaskPriority::Analytical,
            move |_| {
                let mut r = qb.reserve(4096).unwrap();
                r.try_grow(8192).unwrap();
                r.shrink(4096);
                drop(r);
                done_ref.fetch_add(1, Ordering::Release);
            },
        )
        .unwrap();
    }
    pool.shutdown();
    assert_eq!(done.load(Ordering::Acquire), 64);
    for qb in &queries {
        assert_eq!(qb.reserved_bytes(), 0);
    }
    assert_eq!(mm.root_tracker().reserved_bytes(), 0);
}

#[test]
fn transfer_to_is_atomic_and_zero_spike_under_concurrency() {
    let mm = test_manager(64 * 1024 * 1024, DEFAULT_THREAD_LOCAL_SLAB_BYTES);
    let io_pool = mm.pool_tracker(MemoryPool::IoBuffer);
    let buf_pool = mm.pool_tracker(MemoryPool::BufferManager);
    let q_a = mm
        .create_query_tracker(QueryId::new_v7(), Some(8 * 1024 * 1024))
        .unwrap();
    let q_b = mm
        .create_query_tracker(QueryId::new_v7(), Some(512 * 1024))
        .unwrap();

    // 1. Failing transfer (B lacks capacity): A retains ownership & accounting, Engine has zero spike.
    let mut res = q_a.reserve(1024 * 1024).unwrap();
    assert_eq!(mm.root_tracker().reserved_bytes(), 1024 * 1024);
    assert_eq!(mm.root_tracker().peak_reserved_bytes(), 1024 * 1024);

    let err = res.transfer_to(&q_b).unwrap_err();
    assert_eq!(err.kind(), ErrorKind::ResourceExhausted);
    assert_eq!(err.sqlstate(), "53200");
    assert_eq!(res.tracker().scope(), q_a.scope());
    assert_eq!(q_a.reserved_bytes(), 1024 * 1024);
    assert_eq!(q_b.reserved_bytes(), 0);
    assert_eq!(mm.root_tracker().reserved_bytes(), 1024 * 1024);
    assert_eq!(mm.root_tracker().peak_reserved_bytes(), 1024 * 1024);

    // 2. Raise B limit and transfer A -> B (same parent pool) then B -> IoBuffer -> BufferManager (cross-parent).
    q_b.set_limit_bytes(4 * 1024 * 1024).unwrap();
    res.transfer_to(&q_b).unwrap();
    assert_eq!(res.tracker().scope(), q_b.scope());
    assert_eq!(q_a.reserved_bytes(), 0);
    assert_eq!(q_b.reserved_bytes(), 1024 * 1024);
    assert_eq!(mm.root_tracker().peak_reserved_bytes(), 1024 * 1024);

    // Partial transfer: split 256 KiB from Q_B to IoBuffer.
    let mut split = res.transfer_bytes_to(256 * 1024, &io_pool).unwrap();
    assert_eq!(res.reserved_bytes(), 768 * 1024);
    assert_eq!(split.reserved_bytes(), 256 * 1024);
    assert_eq!(q_b.reserved_bytes(), 768 * 1024);
    assert_eq!(io_pool.reserved_bytes(), 256 * 1024);
    assert_eq!(mm.root_tracker().reserved_bytes(), 1024 * 1024);
    assert_eq!(mm.root_tracker().peak_reserved_bytes(), 1024 * 1024);

    // Cross-pool transfer IoBuffer -> BufferManager.
    split.transfer_to(&buf_pool).unwrap();
    assert_eq!(io_pool.reserved_bytes(), 0);
    assert_eq!(buf_pool.reserved_bytes(), 256 * 1024);
    assert_eq!(mm.root_tracker().reserved_bytes(), 1024 * 1024);
    assert_eq!(mm.root_tracker().peak_reserved_bytes(), 1024 * 1024);

    // Invalid partial transfer (> held bytes) and cross-MemoryManager transfer rejected cleanly.
    assert_eq!(
        split
            .transfer_bytes_to(512 * 1024, &q_a)
            .unwrap_err()
            .kind(),
        ErrorKind::InvalidInput
    );
    let other_mm = test_manager(64 * 1024 * 1024, DEFAULT_THREAD_LOCAL_SLAB_BYTES);
    let other_q = other_mm
        .create_query_tracker(QueryId::new_v7(), Some(4 * 1024 * 1024))
        .unwrap();
    assert_eq!(
        split.transfer_to(&other_q).unwrap_err().kind(),
        ErrorKind::InvalidInput
    );

    drop(split);
    drop(res);
    brew_runtime::flush_current_thread_slab();
    assert_eq!(mm.root_tracker().reserved_bytes(), 0);

    // 3. Concurrent transfer_to stress test: 8 threads hold 1 MiB each (= 8 MiB total)
    //    and ping-pong transfer across 2 query trackers + IoBuffer + BufferManager 2,000 times each.
    //    Peak root.reserved_bytes MUST NEVER exceed exactly 8 MiB (zero transient doubling!).
    let stress_mm = test_manager(16 * 1024 * 1024, DEFAULT_THREAD_LOCAL_SLAB_BYTES);
    let targets = vec![
        stress_mm
            .create_query_tracker(QueryId::new_v7(), Some(12 * 1024 * 1024))
            .unwrap(),
        stress_mm
            .create_query_tracker(QueryId::new_v7(), Some(12 * 1024 * 1024))
            .unwrap(),
        stress_mm.pool_tracker(MemoryPool::IoBuffer),
        stress_mm.pool_tracker(MemoryPool::BufferManager),
    ];

    const THREADS: usize = 8;
    const CHUNK: usize = 1024 * 1024;
    const TOTAL_HELD: usize = THREADS * CHUNK;

    let initial_allocations: Vec<_> = (0..THREADS)
        .map(|i| {
            let tracker = targets[i % targets.len()].operator_tracker();
            let token = tracker.reserve(CHUNK).unwrap();
            Allocator::new(tracker)
                .allocate_reserved(Layout::from_size_align(CHUNK, 64).unwrap(), token)
                .unwrap()
        })
        .collect();
    assert_eq!(stress_mm.root_tracker().reserved_bytes(), TOTAL_HELD);
    assert_eq!(stress_mm.root_tracker().peak_reserved_bytes(), TOTAL_HELD);

    let barrier = Arc::new(Barrier::new(THREADS + 1));
    let done = Arc::new(AtomicBool::new(false));
    let mut joins = Vec::new();
    for (tid, mut allocation) in initial_allocations.into_iter().enumerate() {
        let ts = targets.clone();
        let b = Arc::clone(&barrier);
        joins.push(thread::spawn(move || {
            b.wait();
            for step in 0..2_000usize {
                let next = &ts[(tid + step + 1) % ts.len()];
                allocation.transfer_to(next).unwrap();
            }
            allocation
        }));
    }

    // Observer thread continuously asserts root.reserved_bytes == TOTAL_HELD throughout transfers.
    let observer_mm = stress_mm.clone();
    let observer_done = Arc::clone(&done);
    let observer_barrier = Arc::clone(&barrier);
    let observer = thread::spawn(move || {
        observer_barrier.wait();
        while !observer_done.load(Ordering::Acquire) {
            assert_eq!(
                observer_mm.root_tracker().allocation_stats().live_bytes,
                TOTAL_HELD
            );
            assert_eq!(
                observer_mm.root_tracker().reserved_bytes(),
                TOTAL_HELD,
                "root.reserved_bytes fluctuated during concurrent transfer_to"
            );
            thread::yield_now();
        }
    });

    let returned: Vec<_> = joins.into_iter().map(|j| j.join().unwrap()).collect();
    done.store(true, Ordering::Release);
    observer.join().unwrap();

    assert_eq!(stress_mm.root_tracker().reserved_bytes(), TOTAL_HELD);
    assert_eq!(
        stress_mm.root_tracker().peak_reserved_bytes(),
        TOTAL_HELD,
        "concurrent transfer_to caused transient memory spike above TOTAL_HELD"
    );
    assert_eq!(
        stress_mm.root_tracker().allocation_stats().live_bytes,
        TOTAL_HELD
    );
    drop(returned);
    assert_eq!(stress_mm.root_tracker().allocation_stats().live_bytes, 0);
    brew_runtime::flush_current_thread_slab();
    assert_eq!(stress_mm.root_tracker().reserved_bytes(), 0);
}

struct RecordingSoftHook {
    stage: SoftReclaimStage,
    reclaim_amount: usize,
    log: Arc<Mutex<Vec<SoftReclaimStage>>>,
    held: Arc<Mutex<Option<MemoryReservation>>>,
}

impl SoftReclaimHook for RecordingSoftHook {
    fn stage(&self) -> SoftReclaimStage {
        self.stage
    }

    fn reclaim(&self, target_bytes: usize) -> usize {
        self.log.lock().unwrap().push(self.stage);
        let mut guard = self.held.lock().unwrap();
        if let Some(res) = guard.as_mut() {
            let freed = target_bytes
                .min(self.reclaim_amount)
                .min(res.reserved_bytes());
            res.shrink(freed);
            freed
        } else {
            0
        }
    }
}

struct AsyncSpillOperator {
    reservation: Arc<Mutex<MemoryReservation>>,
    triggered: Arc<AtomicBool>,
    release_delay: Duration,
    released_at: Arc<Mutex<Option<Instant>>>,
    budget: Arc<brew_runtime::MemoryTracker>,
}

impl SpillHandle for AsyncSpillOperator {
    fn spillable_bytes(&self) -> usize {
        self.reservation.lock().unwrap().reserved_bytes()
    }

    fn request_reclaim(&self, req: ReclaimRequest) {
        if self
            .triggered
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_ok()
        {
            let res = Arc::clone(&self.reservation);
            let delay = self.release_delay;
            let released_at = Arc::clone(&self.released_at);
            let budget = Arc::clone(&self.budget);
            thread::spawn(move || {
                thread::sleep(delay);
                let mut guard = res.lock().unwrap();
                let to_free = req.target_bytes.min(guard.reserved_bytes());
                guard.shrink(to_free);
                budget.record_spilled_bytes(to_free);
                *released_at.lock().unwrap() = Some(Instant::now());
            });
        }
    }
}

struct StubbornSpillOperator;

impl SpillHandle for StubbornSpillOperator {
    fn spillable_bytes(&self) -> usize {
        1024
    }

    fn request_reclaim(&self, _req: ReclaimRequest) {
        // Deliberately refuses to free memory to exercise bounded timeout rejection.
    }
}

#[test]
fn four_stage_watermarks_soft_order_cross_query_spill_and_headroom_isolation() {
    // Engine limit = 10 MiB => soft = 7.5 MiB (75%), spill = 8.5 MiB (85%),
    // hard = 9.2 MiB (92%), ReservedHeadroom = 0.8 MiB (8%).
    let limit = 10 * 1024 * 1024;
    let mm = test_manager(limit, DEFAULT_THREAD_LOCAL_SLAB_BYTES);
    let wm = mm.config();
    let soft_bytes = wm.soft_limit_bytes(limit);
    let spill_bytes = wm.spill_limit_bytes(limit);
    let hard_bytes = wm.hard_limit_bytes(limit);
    let headroom_bytes = wm.reserved_headroom_bytes(limit);
    assert_eq!(hard_bytes + headroom_bytes, limit);

    // 1. Verify strict 3-step soft reclaim ordering at >= 75%:
    //    register hooks in REVERSE order to prove MemoryManager enforces stage order.
    let hook_log = Arc::new(Mutex::new(Vec::new()));
    let buf_pool = mm.pool_tracker(MemoryPool::BufferManager);
    let hook_res = Arc::new(Mutex::new(Some(buf_pool.reserve(512 * 1024).unwrap())));

    let _g3 = mm.register_soft_reclaim_hook(Arc::new(RecordingSoftHook {
        stage: SoftReclaimStage::FlushWriteBuffers,
        reclaim_amount: 0,
        log: Arc::clone(&hook_log),
        held: Arc::new(Mutex::new(None)),
    }));
    let _g2 = mm.register_soft_reclaim_hook(Arc::new(RecordingSoftHook {
        stage: SoftReclaimStage::EvictBufferCache,
        reclaim_amount: 128 * 1024,
        log: Arc::clone(&hook_log),
        held: Arc::clone(&hook_res),
    }));
    let _g1 = mm.register_soft_reclaim_hook(Arc::new(RecordingSoftHook {
        stage: SoftReclaimStage::ShrinkReadahead,
        reclaim_amount: 0,
        log: Arc::clone(&hook_log),
        held: Arc::new(Mutex::new(None)),
    }));

    let q_b = mm
        .create_query_tracker(QueryId::new_v7(), Some(limit))
        .unwrap();
    let q_a = mm
        .create_query_tracker(QueryId::new_v7(), Some(limit))
        .unwrap();

    // Push into Soft (>= 75%): hooks must run ShrinkReadahead -> EvictBufferCache -> FlushWriteBuffers.
    let fill_to_soft = soft_bytes - mm.root_tracker().reserved_bytes() + 256 * 1024;
    let res_b = Arc::new(Mutex::new(q_b.reserve(fill_to_soft).unwrap()));
    {
        let recorded = hook_log.lock().unwrap();
        assert!(recorded.len() >= 3, "all 3 soft reclaim stages must run");
        assert_eq!(
            &recorded[0..3],
            &[
                SoftReclaimStage::ShrinkReadahead,
                SoftReclaimStage::EvictBufferCache,
                SoftReclaimStage::FlushWriteBuffers,
            ]
        );
    }

    // Release the hook reservation and unregister hooks for clean subsequent watermark assertions.
    drop(_g1);
    drop(_g2);
    drop(_g3);
    *hook_res.lock().unwrap() = None;

    // 2. Push into Hard (>= 85% and < 92%) and verify pressure transitions.
    {
        let mut guard = res_b.lock().unwrap();
        let need_for_hard = spill_bytes - mm.root_tracker().reserved_bytes() + 64 * 1024;
        guard.try_grow(need_for_hard).unwrap();
    }
    assert_eq!(mm.pressure(), MemoryPressure::Spill);

    // 3. Cross-query SpillHandle reclamation:
    //    Query B holds >85%; Query A requests +1 MiB via grow_or_reclaim (would exceed 92% hard limit).
    //    Query A MUST wait until Query B asynchronously spills and shrinks, then succeed!
    let released_at = Arc::new(Mutex::new(None));
    let spill_triggered = Arc::new(AtomicBool::new(false));
    let _spill_guard = q_b.register_spill_handle(Arc::new(AsyncSpillOperator {
        reservation: Arc::clone(&res_b),
        triggered: Arc::clone(&spill_triggered),
        release_delay: Duration::from_millis(30),
        released_at: Arc::clone(&released_at),
        budget: Arc::clone(&q_b),
    }));

    let mut res_a = q_a
        .reserve_or_reclaim(1024 * 1024, Duration::from_secs(2))
        .expect("Query A must succeed after Query B spills");
    let approved_at = Instant::now();

    assert!(spill_triggered.load(Ordering::Acquire));
    let b_released = released_at
        .lock()
        .unwrap()
        .expect("Query B must have released memory before Query A was approved");
    assert!(
        approved_at >= b_released,
        "Query A must never be approved before Query B actually freed bytes"
    );
    assert!(mm.root_tracker().reserved_bytes() <= hard_bytes);
    let snap = mm.metrics_snapshot();
    assert!(snap.spill_triggers_total >= 1);
    assert!(snap.spilled_bytes_total > 0);
    drop(_spill_guard);

    // 4. Fill right up to the exact 92% hard watermark (`Critical` pressure) and test:
    //    (a) Normal allocations are strictly rejected (even 1 byte) after bounded timeout;
    //    (b) AllocationPriority::CriticalCommit succeeds inside 8% ReservedHeadroom;
    //    (c) CriticalCommit itself cannot exceed 100% engine_limit_bytes.
    let gap_to_hard = hard_bytes - mm.root_tracker().reserved_bytes();
    if gap_to_hard > 0 {
        res_a.try_grow(gap_to_hard).unwrap();
    }
    assert_eq!(mm.root_tracker().reserved_bytes(), hard_bytes);
    assert_eq!(mm.pressure(), MemoryPressure::Critical);
    assert_eq!(mm.metrics_snapshot().headroom_used_bytes, 0);

    // Register a stubborn spill handle that frees nothing, verify bounded timeout -> ResourceExhausted.
    let _stubborn = q_b.register_spill_handle(Arc::new(StubbornSpillOperator));
    let start = Instant::now();
    let err = res_a
        .grow_or_reclaim(1, Duration::from_millis(40))
        .unwrap_err();
    assert_eq!(err.kind(), ErrorKind::ResourceExhausted);
    assert_eq!(err.sqlstate(), "53200");
    assert!(
        start.elapsed() >= Duration::from_millis(35),
        "grow_or_reclaim should wait up to bounded timeout before rejecting"
    );
    assert_eq!(
        mm.root_tracker().reserved_bytes(),
        hard_bytes,
        "Normal allocation must NEVER encroach on 8% ReservedHeadroom"
    );

    // Privileged CriticalCommit path succeeds inside the 8% ReservedHeadroom!
    let ledger_pool = mm.pool_tracker(MemoryPool::Ledger);
    let mut crit = ledger_pool
        .reserve_with_priority(headroom_bytes / 2, AllocationPriority::CriticalCommit)
        .expect("CriticalCommit must be able to use 8% ReservedHeadroom");
    assert_eq!(
        mm.metrics_snapshot().headroom_used_bytes,
        headroom_bytes / 2
    );
    assert_eq!(mm.pressure(), MemoryPressure::Critical);

    // Normal allocation is still strictly rejected while CriticalCommit uses headroom.
    assert_eq!(
        q_a.reserve(1).unwrap_err().kind(),
        ErrorKind::ResourceExhausted
    );

    // CriticalCommit can consume up to the full remaining headroom (100% of engine budget),
    // but cannot exceed 100%.
    let remaining_headroom = limit - mm.root_tracker().reserved_bytes();
    crit.try_grow(remaining_headroom).unwrap();
    assert_eq!(mm.root_tracker().reserved_bytes(), limit);
    assert_eq!(mm.metrics_snapshot().headroom_used_bytes, headroom_bytes);
    assert_eq!(
        crit.try_grow(1).unwrap_err().kind(),
        ErrorKind::ResourceExhausted
    );

    // Clean up everything and verify exact zero ledger return.
    drop(crit);
    drop(_stubborn);
    drop(res_a);
    res_b.lock().unwrap().release();
    brew_runtime::flush_current_thread_slab();
    assert_eq!(mm.root_tracker().reserved_bytes(), 0);
    assert_eq!(mm.metrics_snapshot().headroom_used_bytes, 0);
    assert_eq!(mm.pressure(), MemoryPressure::Normal);
}

#[test]
fn per_query_spill_reclaim_with_registered_config() {
    let runtime_cfg = MemoryManagerConfig::default();
    let mm = MemoryManager::new(runtime_cfg.clone(), usize::MAX).unwrap();
    assert_eq!(
        mm.engine_limit_bytes(),
        runtime_cfg.limit_bytes.as_usize().unwrap()
    );

    // Engine has 4 GiB, while this single query tracker has a tight 1 MiB ceiling.
    let qid = QueryId::new_v7();
    let qb = mm.create_query_tracker(qid, Some(1024 * 1024)).unwrap();
    let held = Arc::new(Mutex::new(qb.reserve(800 * 1024).unwrap()));

    // Register a synchronous SpillHandle on this query tracker that frees 500 KiB on demand.
    struct SyncQuerySpill {
        held: Arc<Mutex<MemoryReservation>>,
        budget: Arc<brew_runtime::MemoryTracker>,
        calls: Arc<AtomicUsize>,
    }

    impl SpillHandle for SyncQuerySpill {
        fn spillable_bytes(&self) -> usize {
            self.held.lock().unwrap().reserved_bytes()
        }

        fn request_reclaim(&self, req: ReclaimRequest) {
            self.calls.fetch_add(1, Ordering::AcqRel);
            let mut guard = self.held.lock().unwrap();
            let free = req.target_bytes.min(guard.reserved_bytes());
            guard.shrink(free);
            self.budget.record_spilled_bytes(free);
        }
    }

    let calls = Arc::new(AtomicUsize::new(0));
    let guard = qb
        .operator_tracker()
        .register_spill_handle(Arc::new(SyncQuerySpill {
            held: Arc::clone(&held),
            budget: Arc::clone(&qb),
            calls: Arc::clone(&calls),
        }));

    // Requesting +500 KiB exceeds the 1 MiB per-query limit (800 KiB + 500 KiB = 1300 KiB),
    // triggers the local SpillHandle, frees 300 KiB, and succeeds on retry!
    let mut r2 = qb
        .operator_tracker()
        .reserve_or_reclaim(500 * 1024, Duration::from_millis(200))
        .expect("per-query spill must free enough bytes for retry to succeed");
    assert!(calls.load(Ordering::Acquire) >= 1);
    assert!(qb.reserved_bytes() <= 1024 * 1024);

    // Unregister spill handle and verify un-reclaimable per-query overflow returns ResourceExhausted.
    drop(guard);
    let err = r2
        .grow_or_reclaim(1024 * 1024, Duration::from_millis(30))
        .unwrap_err();
    assert_eq!(err.kind(), ErrorKind::ResourceExhausted);
    assert_eq!(err.sqlstate(), "53200");
    assert_eq!(err.metadata().query_id, Some(qid));

    drop(r2);
    held.lock().unwrap().release();
    brew_runtime::flush_current_thread_slab();
    assert_eq!(qb.reserved_bytes(), 0);
    assert_eq!(mm.root_tracker().reserved_bytes(), 0);
}

#[test]
fn managed_resize_charges_deltas_but_a_second_block_needs_full_capacity() {
    let mm = test_manager(1024 * 1024, 1);
    let query = mm
        .create_query_tracker(QueryId::new_v7(), Some(80))
        .unwrap();
    let owner = Allocator::new(query.clone()).for_operator();
    let arena = Arena::new(owner.clone(), 128).unwrap();
    for (size, align) in [
        (1, 0),
        (12, 3),
        (usize::MAX, 1),
        (isize::MAX as usize, 4096),
    ] {
        assert!(arena.allocate(size, align).is_err());
    }
    assert!(owner.allocate(Layout::new::<()>()).is_err());
    assert_eq!(mm.root_tracker().peak_reserved_bytes(), 0);
    let mut block = owner
        .allocate(Layout::from_size_align(48, 4096).unwrap())
        .unwrap();
    block.as_mut_slice().fill(7);
    let addr = block.as_slice().as_ptr();
    assert_eq!(addr as usize % 4096, 0);
    for n in [0, usize::MAX, 81] {
        assert!(block.resize(n).is_err());
        assert_eq!(block.as_slice().as_ptr(), addr);
        assert_eq!(block.as_slice(), &[7; 48]);
        assert_eq!(query.reserved_bytes(), 48);
    }
    assert!(owner.allocate(Layout::new::<[u8; 80]>()).is_err());
    block.resize(80).unwrap();
    assert_eq!(block.as_slice().as_ptr() as usize % 4096, 0);
    assert_eq!(&block.as_slice()[48..], &[0; 32]);
    block.resize(16).unwrap();
    assert_eq!(block.as_slice(), &[7; 16]);
    assert_eq!(mm.root_tracker().reserved_bytes(), 16);
    assert_eq!(mm.root_tracker().peak_reserved_bytes(), 80);
    drop(block);
    let stats = mm.root_tracker().allocation_stats();
    assert_eq!(stats, owner.tracker().allocation_stats());
    assert_eq!(stats.allocated_bytes, 80);
    assert_eq!(stats.freed_bytes, 80);
    assert_eq!(stats.live_bytes, 0);
}

#[test]
fn transfers_skip_every_common_ancestor_and_preserve_failed_owner() {
    let mm = test_manager(1024 * 1024, 1);
    let pool = mm.pool_tracker(MemoryPool::Queries);
    pool.set_limit_bytes(64).unwrap();
    let a = mm
        .create_query_tracker(QueryId::new_v7(), Some(64))
        .unwrap();
    let b = mm
        .create_query_tracker(QueryId::new_v7(), Some(32))
        .unwrap();
    let from = Allocator::new(a.clone()).for_operator();
    let to = Allocator::new(b.clone()).for_operator();
    let mut block = from.allocate(Layout::new::<[u64; 8]>()).unwrap();
    let before = mm.root_tracker().allocation_stats();
    let cas = mm.metrics_snapshot().root_updates_total;
    let foreign = test_manager(1024 * 1024, 1);
    let other = Allocator::new(foreign.pool_tracker(MemoryPool::Background));
    for target in [&to, &other] {
        assert!(block.transfer_to(target.tracker()).is_err());
        assert!(Arc::ptr_eq(block.tracker(), from.tracker()));
        assert_eq!(from.tracker().allocation_stats(), before);
        assert_eq!(target.tracker().allocation_stats(), Default::default());
    }
    b.set_limit_bytes(64).unwrap();
    block.transfer_to(to.tracker()).unwrap();
    assert_eq!(a.reserved_bytes(), 0);
    assert_eq!(b.reserved_bytes(), 64);
    assert_eq!(from.tracker().allocation_stats().transferred_out_bytes, 64);
    assert_eq!(to.tracker().allocation_stats().transferred_in_bytes, 64);
    let second = to.for_operator();
    block.transfer_to(second.tracker()).unwrap();
    assert_eq!(to.tracker().allocation_stats().live_bytes, 0);
    assert_eq!(second.tracker().allocation_stats().live_bytes, 64);
    block.transfer_to(&pool).unwrap();
    assert_eq!(b.reserved_bytes(), 0);
    block.transfer_to(from.tracker()).unwrap();
    assert_eq!(pool.allocation_stats(), before);
    assert_eq!(mm.root_tracker().allocation_stats(), before);
    assert_eq!(mm.metrics_snapshot().root_updates_total, cas);
    drop(block);
    assert_eq!(mm.root_tracker().reserved_bytes(), 0);
    assert_eq!(from.tracker().allocation_stats().freed_bytes, 64);
}

#[test]
fn shared_allocations_outlive_workers_without_slab_or_operator_drift() {
    let mm = test_manager(64 * 1024 * 1024, 4096);
    let q = mm.create_query_tracker(QueryId::new_v7(), None).unwrap();
    let owner = Allocator::new(q.clone()).for_operator();
    let first = Arc::new(owner.allocate(Layout::new::<[u64; 8]>()).unwrap());
    assert_eq!(mm.root_tracker().reserved_bytes(), 4096);
    assert_eq!(mm.root_tracker().allocation_stats().live_bytes, 64);
    let peer = first.clone();
    drop(first);
    thread::spawn(move || drop(peer)).join().unwrap();
    assert_eq!(mm.root_tracker().allocation_stats().live_bytes, 0);
    assert_eq!(mm.root_tracker().reserved_bytes(), 4096 - 64);
    brew_runtime::flush_current_thread_slab();
    let (tx, rx) = std::sync::mpsc::sync_channel(128);
    thread::scope(|scope| {
        let mut producers = Vec::new();
        for _ in 0..4 {
            let tx = tx.clone();
            let owner = owner.clone();
            producers.push(scope.spawn(move || {
                for _ in 0..5000 {
                    tx.send(owner.allocate(Layout::new::<[u64; 8]>()).unwrap())
                        .unwrap();
                }
            }));
        }
        drop(tx);
        for allocation in rx {
            drop(allocation);
        }
        // Scope exit alone can precede TLS destructors. Join after draining
        // the bounded channel so each producer has returned its slab credit.
        for producer in producers {
            producer.join().unwrap();
        }
    });
    assert_eq!(q.reserved_bytes(), 0);
    assert_eq!(mm.root_tracker().reserved_bytes(), 0);
    let stats = mm.root_tracker().allocation_stats();
    assert_eq!(stats.live_bytes, 0);
    assert_eq!(stats.allocated_bytes, 20001 * 64);
    assert_eq!(stats.freed_bytes, stats.allocated_bytes);
    assert_eq!(
        owner.tracker().allocation_stats().freed_bytes,
        stats.freed_bytes
    );
}

#[test]
fn consume_reserved_at_capacity_rejects_wrong_owner_priority_or_size() {
    let mm = test_manager(1024 * 1024, 1);
    let query = mm
        .create_query_tracker(QueryId::new_v7(), Some(64))
        .unwrap();
    let tracker = query.operator_tracker();
    let owner = Allocator::new(tracker.clone());
    let layout = Layout::new::<[u64; 8]>();
    assert!(tracker.set_limit_bytes(4096).is_err());
    drop(tracker.reserve(64).unwrap());
    assert_eq!(mm.root_tracker().reserved_bytes(), 0);
    let token = tracker.reserve(64).unwrap();
    assert_eq!(tracker.reserved_bytes(), 64);
    assert_eq!(mm.root_tracker().allocation_stats().live_bytes, 0);
    assert!(owner.allocate(layout).is_err());
    let before = mm.metrics_snapshot().root_updates_total;
    let block = owner.allocate_reserved(layout, token).unwrap();
    assert!(Arc::ptr_eq(block.tracker(), &tracker));
    assert_eq!(mm.metrics_snapshot().root_updates_total, before);
    assert_eq!(mm.root_tracker().reserved_bytes(), 64);
    assert_eq!(mm.metrics_snapshot().root.managed.live_bytes, 64);
    drop(block);
    let before = mm.root_tracker().allocation_stats();
    let reject = |token| {
        assert!(owner.allocate_reserved(layout, token).is_err());
        assert_eq!(mm.root_tracker().reserved_bytes(), 0);
        assert_eq!(tracker.reserved_bytes(), 0);
        assert_eq!(mm.root_tracker().allocation_stats(), before);
    };
    reject(tracker.reserve(63).unwrap());
    reject(query.operator_tracker().reserve(64).unwrap());
    reject(
        tracker
            .reserve_with_priority(64, AllocationPriority::CriticalCommit)
            .unwrap(),
    );
    let critical = Allocator::with_priority(tracker.clone(), AllocationPriority::CriticalCommit);
    assert!(
        critical
            .allocate_reserved(layout, tracker.reserve(64).unwrap())
            .is_err()
    );
    assert_eq!(mm.root_tracker().reserved_bytes(), 0);
    let small = owner
        .allocate_reserved(Layout::new::<u64>(), tracker.reserve(64).unwrap())
        .unwrap();
    assert_eq!(mm.root_tracker().reserved_bytes(), 8);
    assert_eq!(tracker.reserved_bytes(), 8);
    assert_eq!(tracker.snapshot().managed.live_bytes, 8);
    drop(small);
    assert_eq!(mm.root_tracker().reserved_bytes(), 0);
}

#[test]
fn pool_limit_rejection_rolls_back_query_and_operator_before_transfer_retry() {
    let mm = test_manager(1024 * 1024, 1);
    let pool = mm.pool_tracker(MemoryPool::Queries);
    let q = mm
        .create_query_tracker(QueryId::new_v7(), Some(128))
        .unwrap();
    let op = q.operator_tracker();
    let source = mm.pool_tracker(MemoryPool::Background).operator_tracker();
    pool.set_limit_bytes(32).unwrap();
    assert!(op.reserve(64).is_err());
    assert_eq!(mm.root_tracker().reserved_bytes(), 0);
    let mut block = Allocator::new(source.clone())
        .allocate(Layout::new::<[u64; 8]>())
        .unwrap();
    let before = mm.metrics_snapshot();
    assert!(block.transfer_to(&op).is_err());
    assert!(Arc::ptr_eq(&source, block.tracker()));
    for t in [&pool, &q, &op] {
        assert_eq!(t.reserved_bytes(), 0);
        assert_eq!(t.allocation_stats(), Default::default());
    }
    pool.set_limit_bytes(64).unwrap();
    block.transfer_to(&op).unwrap();
    assert!(Arc::ptr_eq(&op, block.tracker()));
    for t in [&pool, &q, &op] {
        assert_eq!(t.reserved_bytes(), 64);
        assert_eq!(t.allocation_stats().live_bytes, 64);
    }
    let after = mm.metrics_snapshot();
    assert_eq!(before.root_updates_total, after.root_updates_total);
    assert_eq!(before.root.managed, after.root.managed);
    assert_eq!(source.reserved_bytes(), 0);
    drop(block);
    assert_eq!(mm.root_tracker().reserved_bytes(), 0);
}

#[test]
fn engine_is_the_common_ancestor_even_for_direct_root_reservations() {
    use brew_runtime::MemoryScope;
    let mm = test_manager(10000, 1);
    let root = mm.root_tracker();
    let pool = mm.pool_tracker(MemoryPool::Queries);
    let q = mm
        .create_query_tracker(QueryId::new_v7(), Some(128))
        .unwrap();
    let op = q.operator_tracker();
    assert_eq!(root.scope(), MemoryScope::Engine);
    assert!(root.parent().is_none());
    assert!(Arc::ptr_eq(pool.parent().unwrap(), root));
    assert!(Arc::ptr_eq(q.parent().unwrap(), &pool));
    assert!(Arc::ptr_eq(op.parent().unwrap(), &q));
    assert_eq!(op.scope(), MemoryScope::Operator);
    assert_eq!(op.snapshot().limit_bytes, None);
    assert!(root.set_limit_bytes(20000).is_err());
    let mut block = Allocator::new(root.clone())
        .allocate(Layout::new::<[u8; 64]>())
        .unwrap();
    let before = mm.metrics_snapshot();
    block.transfer_to(&op).unwrap();
    assert_eq!(op.reserved_bytes(), 64);
    assert_eq!(mm.metrics_snapshot().root, before.root);
    block.transfer_to(root).unwrap();
    assert_eq!(mm.metrics_snapshot().root, before.root);
    assert_eq!(
        mm.metrics_snapshot().root_updates_total,
        before.root_updates_total
    );
    assert_eq!(op.reserved_bytes(), 0);
    drop(block);
    let held = root.reserve(9200).unwrap();
    assert!(op.reserve(1).is_err());
    assert_eq!(op.reserved_bytes(), 0);
    assert_eq!(pool.reserved_bytes(), 0);
    let headroom = root
        .reserve_with_priority(800, AllocationPriority::CriticalCommit)
        .unwrap();
    assert!(
        root.reserve_with_priority(1, AllocationPriority::CriticalCommit)
            .is_err()
    );
    drop((held, headroom));
    assert_eq!(root.reserved_bytes(), 0);
}

#[test]
fn manager_shutdown_keeps_release_paths_but_closes_admission_even_with_cached_credit() {
    let mm = test_manager(1024 * 1024, 4096);
    let weak = Arc::downgrade(&mm);
    let root = mm.root_tracker().clone();
    let q = mm.create_query_tracker(QueryId::new_v7(), None).unwrap();
    let weak_q = Arc::downgrade(&q);
    let op = q.operator_tracker();
    let mut token = op.reserve(32).unwrap();
    let block = Arc::new(
        Allocator::new(op.clone())
            .allocate(Layout::new::<[u8; 64]>())
            .unwrap(),
    );
    let peer = block.clone();
    drop((mm, q, block));
    assert!(weak.upgrade().is_none());
    assert_eq!(root.reserved_bytes(), 4096);
    assert!(token.try_grow(1).is_err());
    assert!(op.reserve(1).is_err());
    assert_eq!(token.reserved_bytes(), 32);
    thread::spawn(move || drop((token, peer))).join().unwrap();
    assert_eq!(root.allocation_stats().live_bytes, 0);
    assert_eq!(root.reserved_bytes(), 4096 - 96);
    assert_eq!(op.reserved_bytes(), 0);
    drop(op);
    brew_runtime::flush_current_thread_slab();
    assert_eq!(root.reserved_bytes(), 0);
    assert!(weak_q.upgrade().is_none());
}

#[test]
fn callbacks_holding_tokens_do_not_form_ownership_cycles() {
    let mm = test_manager(1024 * 1024, 1);
    let root = mm.root_tracker().clone();
    let q = mm.create_query_tracker(QueryId::new_v7(), None).unwrap();
    let weak = Arc::downgrade(&q);
    let hook = mm.register_soft_reclaim_hook(Arc::new(RecordingSoftHook {
        stage: SoftReclaimStage::FlushWriteBuffers,
        reclaim_amount: 32,
        log: Default::default(),
        held: Arc::new(Mutex::new(Some(q.reserve(32).unwrap()))),
    }));
    let guard = q.register_spill_handle(Arc::new(AsyncSpillOperator {
        reservation: Arc::new(Mutex::new(q.reserve(64).unwrap())),
        triggered: Default::default(),
        release_delay: Duration::ZERO,
        released_at: Default::default(),
        budget: q.clone(),
    }));
    drop((mm, q));
    assert_eq!(root.reserved_bytes(), 96);
    drop((guard, hook));
    assert_eq!(root.reserved_bytes(), 0);
    assert!(weak.upgrade().is_none());
}

#[test]
fn pressure_observes_whole_config_versions_and_exact_thresholds() {
    use brew_common::{ByteSize, Ratio};
    let mm = test_manager(10000, 1);
    let mut held = mm
        .root_tracker()
        .empty_reservation(AllocationPriority::Normal);
    for (size, expected) in [
        (7499, MemoryPressure::Normal),
        (7500, MemoryPressure::Reclaim),
        (7501, MemoryPressure::Reclaim),
        (8499, MemoryPressure::Reclaim),
        (8500, MemoryPressure::Spill),
        (8501, MemoryPressure::Spill),
        (9199, MemoryPressure::Spill),
        (9200, MemoryPressure::Critical),
    ] {
        held.try_grow(size - held.reserved_bytes()).unwrap();
        assert_eq!(mm.pressure(), expected);
    }
    assert!(held.try_grow(1).is_err());
    let critical = mm
        .root_tracker()
        .reserve_with_priority(1, AllocationPriority::CriticalCommit)
        .unwrap();
    assert_eq!(mm.root_tracker().reserved_bytes(), 9201);
    assert_eq!(mm.pressure(), MemoryPressure::Critical);
    assert_eq!(mm.metrics_snapshot().headroom_used_bytes, 1);
    assert!(held.try_grow(1).is_err());
    drop(critical);
    held.shrink(1200);
    let old = mm.config();
    let mut next = old.clone();
    next.soft_limit_ratio = Ratio::new(0.50).unwrap();
    next.spill_limit_ratio = Ratio::new(0.70).unwrap();
    next.hard_limit_ratio = Ratio::new(0.80).unwrap();
    mm.update_config(next.clone()).unwrap();
    assert_eq!(mm.pressure(), MemoryPressure::Critical);
    assert!(held.try_grow(1).is_err());
    let mut invalid = next.clone();
    invalid.soft_limit_ratio = Ratio::new(0.75).unwrap();
    assert!(mm.update_config(invalid).is_err());
    let mut frozen = old.clone();
    frozen.limit_bytes = ByteSize::from_bytes(20000);
    assert!(mm.update_config(frozen).is_err());
    assert_eq!(mm.metrics_snapshot().hard_limit_bytes, 8000);
    let barrier = Barrier::new(2);
    thread::scope(|scope| {
        scope.spawn(|| {
            barrier.wait();
            for _ in 0..10000 {
                mm.update_config(old.clone()).unwrap();
                mm.update_config(next.clone()).unwrap();
            }
        });
        barrier.wait();
        for _ in 0..10000 {
            let v = mm.metrics_snapshot();
            assert!(matches!(
                (
                    v.soft_limit_bytes,
                    v.spill_limit_bytes,
                    v.hard_limit_bytes,
                    v.pressure,
                    v.reserved_headroom_bytes
                ),
                (7500, 8500, 9200, MemoryPressure::Reclaim, 800)
                    | (5000, 7000, 8000, MemoryPressure::Critical, 2000)
            ));
        }
    });
}

#[test]
fn aligned_resize_crosses_mapping_boundary_and_zeroes_reexposed_bytes() {
    let mm = test_manager(16 << 20, 1);
    let owner = Allocator::new(mm.pool_tracker(MemoryPool::Background));
    for align in [8, 4096, 8192] {
        let mut block = owner
            .allocate(Layout::from_size_align(1025, align).unwrap())
            .unwrap();
        for next in [4097, 262145, 1048576, 262144, 131071, 262144, 1, 1025] {
            block.as_mut_slice().fill(0x5a);
            let prefix = block.capacity().min(next);
            block.resize(next).unwrap();
            assert_eq!(block.as_slice().as_ptr() as usize % align, 0);
            assert!(block.as_slice()[..prefix].iter().all(|&b| b == 0x5a));
            assert!(block.as_slice()[prefix..].iter().all(|&b| b == 0));
            assert_eq!(mm.root_tracker().reserved_bytes(), next);
            assert_eq!(mm.root_tracker().allocation_stats().live_bytes, next);
        }
    }
    assert_eq!(mm.root_tracker().reserved_bytes(), 0);
}

#[test]
fn physical_backend_survives_transfer_resize_and_remote_drop() {
    // There is no global KegAllocator in this executable, including
    // when the managed path is compiled with the keg feature.
    let mm = test_manager(8 << 20, 1);
    let owner = mm.create_query_tracker(QueryId::new_v7(), None).unwrap();
    let target = mm.pool_tracker(MemoryPool::Background);
    let allocator = Allocator::new(owner).for_operator();
    let layout = Layout::from_size_align(16385, 4096).unwrap();
    let token = allocator.tracker().reserve(layout.size()).unwrap();
    let mut block = allocator.allocate_reserved(layout, token).unwrap();
    assert!(block.as_slice().iter().all(|&b| b == 0));
    block.as_mut_slice().fill(42);
    let ptr = block.as_slice().as_ptr();
    let before = mm.root_tracker().snapshot();
    target.set_limit_bytes(layout.size() - 1).unwrap();
    assert!(block.transfer_to(&target).is_err());
    assert!(Arc::ptr_eq(block.tracker(), allocator.tracker()));
    target.set_limit_bytes(1 << 20).unwrap();
    block.transfer_to(&target).unwrap();
    assert_eq!(block.as_slice().as_ptr(), ptr);
    assert_eq!(mm.root_tracker().snapshot(), before);
    assert!(block.resize(2 << 20).is_err());
    assert_eq!(block.as_slice().as_ptr(), ptr);
    assert_eq!(mm.root_tracker().snapshot(), before);

    thread::spawn(move || {
        for size in [262145, 524288, 65536, 262144] {
            block.resize(size).unwrap();
            assert_eq!(block.as_slice().as_ptr() as usize % 4096, 0);
            assert!(block.as_slice()[..layout.size()].iter().all(|&b| b == 42));
            assert!(block.as_slice()[layout.size()..].iter().all(|&b| b == 0));
        }
        drop(block);
    })
    .join()
    .unwrap();
    assert_eq!(target.reserved_bytes(), 0);
    assert_eq!(mm.root_tracker().reserved_bytes(), 0);
    assert_eq!(mm.root_tracker().allocation_stats().live_bytes, 0);
}

#[test]
fn cross_thread_resize_transfer_and_free_preserve_all_scope_totals() {
    let mm = test_manager(64 << 20, 1);
    let q = mm.create_query_tracker(QueryId::new_v7(), None).unwrap();
    let op = q.operator_tracker();
    let target = mm.pool_tracker(MemoryPool::IoBuffer);
    let count = 96;
    let allocator = Allocator::new(op.clone());
    let blocks: Vec<_> = (0..count)
        .map(|_| allocator.allocate(Layout::new::<[u8; 64]>()).unwrap())
        .collect();
    let resized = thread::scope(|s| {
        let joins: Vec<_> = blocks
            .into_iter()
            .map(|mut block| {
                let target = &target;
                s.spawn(move || {
                    block.resize(128).unwrap();
                    block.transfer_to(target).unwrap();
                    block.resize(32).unwrap();
                    block
                })
            })
            .collect();
        joins
            .into_iter()
            .map(|j| j.join().unwrap())
            .collect::<Vec<_>>()
    });
    for tracker in [&op, &q, &mm.pool_tracker(MemoryPool::Queries)] {
        let stats = tracker.allocation_stats();
        assert_eq!(stats.live_bytes, 0);
        assert_eq!(stats.allocated_bytes, count * 128);
        assert_eq!(stats.transferred_out_bytes, count * 128);
        assert_eq!(stats.freed_bytes, 0);
    }
    assert_eq!(target.allocation_stats().transferred_in_bytes, count * 128);
    assert_eq!(target.allocation_stats().live_bytes as u64, count * 32);
    drop(resized);
    assert_eq!(target.allocation_stats().freed_bytes, count * 128);
    let stats = mm.root_tracker().allocation_stats();
    assert_eq!(stats.live_bytes, 0);
    assert_eq!(stats.allocated_bytes, count * 128);
    assert_eq!(stats.freed_bytes, count * 128);
    assert_eq!(
        (stats.transferred_in_bytes, stats.transferred_out_bytes),
        (0, 0)
    );
    assert_eq!(mm.root_tracker().reserved_bytes(), 0);
}

#[test]
fn allocation_ownership_is_independent_of_current_thread() {
    let mm = test_manager(1024 * 1024, 1);
    let qa = QueryId::new_v7();
    let qb = QueryId::new_v7();
    let a = mm.create_query_tracker(qa, Some(128)).unwrap();
    let b = mm.create_query_tracker(qb, Some(32)).unwrap();
    let status = |query| ThreadStatus {
        query_id: Some(query),
        ..Default::default()
    };
    let allocate = || {
        CurrentThread::scope(status(qa), || {
            Allocator::new(a.clone())
                .allocate(Layout::new::<[u8; 48]>())
                .unwrap()
        })
    };
    let mut block = allocate();
    CurrentThread::scope(status(qb), || {
        block.resize(64).unwrap();
        assert!(block.transfer_to(&b).is_err());
        assert!(Arc::ptr_eq(block.tracker(), &a));
        assert_eq!(a.allocation_stats().live_bytes, 64);
        assert_eq!(b.allocation_stats().live_bytes, 0);
        drop(block);
        assert_eq!(a.allocation_stats().live_bytes, 0);
    });
    b.set_limit_bytes(128).unwrap();
    let mut block = allocate();
    CurrentThread::scope(status(qb), || {
        block.transfer_to(&b).unwrap();
        assert!(Arc::ptr_eq(block.tracker(), &b));
        assert_eq!(a.allocation_stats().live_bytes, 0);
        assert_eq!(b.allocation_stats().live_bytes, 48);
        drop(block);
    });
    brew_runtime::flush_current_thread_slab();
    assert_eq!(b.allocation_stats().live_bytes, 0);
    assert_eq!(a.allocation_stats().transferred_out_bytes, 48);
    assert_eq!(b.allocation_stats().transferred_in_bytes, 48);
    assert_eq!(mm.root_tracker().reserved_bytes(), 0);
}
