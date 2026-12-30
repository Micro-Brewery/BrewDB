//! Contract and concurrency stress tests for `MemoryManager` (`docs/zh/design/runtime.md` §4 & §8 #3, #4).

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Barrier, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use brew_common::{ErrorKind, QueryId};
use brew_runtime::{
    AllocationPriority, BudgetDomain, DEFAULT_THREAD_LOCAL_SLAB_BYTES, MemoryManager,
    MemoryManagerConfig, MemoryPressure, MemoryReservation, MemoryWatermarks, ReclaimRequest,
    SoftReclaimHook, SoftReclaimStage, SpillHandle, WorkerPool, WorkerPoolConfig,
    current_thread_slab_cached_bytes,
};

fn test_manager(limit_bytes: usize, slab_bytes: usize) -> MemoryManager {
    MemoryManager::new(MemoryManagerConfig {
        engine_limit_bytes: limit_bytes,
        thread_slab_bytes: slab_bytes,
        default_query_limit_bytes: limit_bytes,
        watermarks: MemoryWatermarks::default(),
        reclaim_timeout: Duration::from_millis(500),
    })
    .expect("valid test MemoryManagerConfig")
}

#[test]
fn three_level_budget_tree_rollup_and_raii_drop() {
    let mm = test_manager(10 * 1024 * 1024, DEFAULT_THREAD_LOCAL_SLAB_BYTES);
    let query_pool = mm.pool_budget(BudgetDomain::QueryPool).unwrap();
    let buffer_pool = mm.pool_budget(BudgetDomain::BufferManager).unwrap();
    mm.set_pool_limit(BudgetDomain::QueryPool, 4 * 1024 * 1024)
        .unwrap();

    let q1 = mm
        .create_query_budget(QueryId::new_v7(), Some(2 * 1024 * 1024))
        .unwrap();
    let q2 = mm
        .create_query_budget(QueryId::new_v7(), Some(3 * 1024 * 1024))
        .unwrap();

    {
        // Large allocations (> 256 KiB) go straight to global accounting for exact rollup assertions.
        let mut r1 = q1.reserve(1024 * 1024).unwrap();
        let mut r2 = q2.reserve(2 * 1024 * 1024).unwrap();
        let r_buf = buffer_pool.reserve(512 * 1024).unwrap();

        assert_eq!(q1.used_bytes(), 1024 * 1024);
        assert_eq!(q2.used_bytes(), 2 * 1024 * 1024);
        assert_eq!(query_pool.used_bytes(), 3 * 1024 * 1024);
        assert_eq!(buffer_pool.used_bytes(), 512 * 1024);
        assert_eq!(mm.used_bytes(), 3 * 1024 * 1024 + 512 * 1024);

        // Exceeding QueryPool cap (4 MiB) must fail without modifying any ledger.
        let err = r2.try_grow(1536 * 1024).unwrap_err();
        assert_eq!(err.kind(), ErrorKind::ResourceExhausted);
        assert_eq!(err.sqlstate(), "53200");
        assert_eq!(q2.used_bytes(), 2 * 1024 * 1024);

        // Exceeding QueryBudget cap (2 MiB) must fail and attach QueryId metadata.
        let err = r1.try_grow(1536 * 1024).unwrap_err();
        assert_eq!(err.kind(), ErrorKind::ResourceExhausted);
        assert_eq!(err.sqlstate(), "53200");
        assert!(err.metadata().query_id.is_some());

        r1.shrink(512 * 1024);
        assert_eq!(r1.reserved_bytes(), 512 * 1024);
        assert_eq!(q1.used_bytes(), 512 * 1024);

        r2.release();
        assert_eq!(r2.reserved_bytes(), 0);
        assert_eq!(q2.used_bytes(), 0);

        drop(r_buf);
        assert_eq!(buffer_pool.used_bytes(), 0);
    }

    MemoryManager::flush_current_thread_slab();
    assert_eq!(q1.used_bytes(), 0);
    assert_eq!(q2.used_bytes(), 0);
    assert_eq!(query_pool.used_bytes(), 0);
    assert_eq!(buffer_pool.used_bytes(), 0);
    assert_eq!(mm.used_bytes(), 0);
}

#[test]
fn thread_local_slab_avoids_global_cas_and_flushes_cleanly_across_threads() {
    let mm = test_manager(128 * 1024 * 1024, DEFAULT_THREAD_LOCAL_SLAB_BYTES);
    let q = mm
        .create_query_budget(QueryId::new_v7(), Some(64 * 1024 * 1024))
        .unwrap();

    // 1. Single-thread proof: 10,000 small grow/shrink cycles hit the 512 KiB ThreadLocalSlab
    //    with drastically fewer global CAS ops than 20,000.
    MemoryManager::flush_current_thread_slab();
    let cas_before = mm.metrics_snapshot().global_cas_ops_total;
    {
        let mut res = q.empty_reservation(AllocationPriority::Normal);
        for _ in 0..10_000 {
            res.try_grow(4096).unwrap();
            res.shrink(4096);
        }
    }
    let cas_after = mm.metrics_snapshot().global_cas_ops_total;
    let cas_delta = cas_after - cas_before;
    assert!(
        cas_delta <= 16,
        "ThreadLocalSlab should absorb 20,000 small ops with <= 16 global CAS ops, got {cas_delta}"
    );
    assert!(
        current_thread_slab_cached_bytes() > 0,
        "slab should hold pre-borrowed bytes before explicit flush"
    );

    MemoryManager::flush_current_thread_slab();
    assert_eq!(current_thread_slab_cached_bytes(), 0);
    assert_eq!(q.used_bytes(), 0);
    assert_eq!(mm.used_bytes(), 0);

    // 2. Multi-threaded high-frequency stress across multiple QueryBudgets:
    //    thread-exit Drop of ThreadLocalSlab must return 100% of bytes to zero drift.
    let queries: Vec<_> = (0..4)
        .map(|_| {
            mm.create_query_budget(QueryId::new_v7(), Some(32 * 1024 * 1024))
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
            qb.used_bytes(),
            0,
            "query budget leaked bytes after thread exit"
        );
    }
    assert_eq!(
        mm.used_bytes(),
        0,
        "engine ledger leaked bytes after threads exited"
    );

    // 3. WorkerPool integration: WorkerLease::drop flushes ThreadLocalSlab deterministically
    //    without waiting for OS worker threads to exit.
    let pool = WorkerPool::new(WorkerPoolConfig {
        worker_threads: 4,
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
        assert_eq!(qb.used_bytes(), 0);
    }
    assert_eq!(mm.used_bytes(), 0);
}

#[test]
fn transfer_to_is_atomic_and_zero_spike_under_concurrency() {
    let mm = test_manager(64 * 1024 * 1024, DEFAULT_THREAD_LOCAL_SLAB_BYTES);
    let io_pool = mm.pool_budget(BudgetDomain::IoBuffer).unwrap();
    let buf_pool = mm.pool_budget(BudgetDomain::BufferManager).unwrap();
    let q_a = mm
        .create_query_budget(QueryId::new_v7(), Some(8 * 1024 * 1024))
        .unwrap();
    let q_b = mm
        .create_query_budget(QueryId::new_v7(), Some(512 * 1024))
        .unwrap();

    // 1. Failing transfer (B lacks capacity): A retains ownership & accounting, Engine has zero spike.
    let mut res = q_a.reserve(1024 * 1024).unwrap();
    assert_eq!(mm.used_bytes(), 1024 * 1024);
    assert_eq!(mm.peak_used_bytes(), 1024 * 1024);

    let err = res.transfer_to(&q_b).unwrap_err();
    assert_eq!(err.kind(), ErrorKind::ResourceExhausted);
    assert_eq!(err.sqlstate(), "53200");
    assert_eq!(res.domain(), q_a.domain());
    assert_eq!(q_a.used_bytes(), 1024 * 1024);
    assert_eq!(q_b.used_bytes(), 0);
    assert_eq!(mm.used_bytes(), 1024 * 1024);
    assert_eq!(mm.peak_used_bytes(), 1024 * 1024);

    // 2. Raise B limit and transfer A -> B (same parent pool) then B -> IoBuffer -> BufferManager (cross-parent).
    q_b.set_limit_bytes(4 * 1024 * 1024).unwrap();
    res.transfer_to(&q_b).unwrap();
    assert_eq!(res.domain(), q_b.domain());
    assert_eq!(q_a.used_bytes(), 0);
    assert_eq!(q_b.used_bytes(), 1024 * 1024);
    assert_eq!(mm.peak_used_bytes(), 1024 * 1024);

    // Partial transfer: split 256 KiB from Q_B to IoBuffer.
    let mut split = res.transfer_bytes_to(256 * 1024, &io_pool).unwrap();
    assert_eq!(res.reserved_bytes(), 768 * 1024);
    assert_eq!(split.reserved_bytes(), 256 * 1024);
    assert_eq!(q_b.used_bytes(), 768 * 1024);
    assert_eq!(io_pool.used_bytes(), 256 * 1024);
    assert_eq!(mm.used_bytes(), 1024 * 1024);
    assert_eq!(mm.peak_used_bytes(), 1024 * 1024);

    // Cross-pool transfer IoBuffer -> BufferManager.
    split.transfer_to(&buf_pool).unwrap();
    assert_eq!(io_pool.used_bytes(), 0);
    assert_eq!(buf_pool.used_bytes(), 256 * 1024);
    assert_eq!(mm.used_bytes(), 1024 * 1024);
    assert_eq!(mm.peak_used_bytes(), 1024 * 1024);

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
        .create_query_budget(QueryId::new_v7(), Some(4 * 1024 * 1024))
        .unwrap();
    assert_eq!(
        split.transfer_to(&other_q).unwrap_err().kind(),
        ErrorKind::InvalidInput
    );

    drop(split);
    drop(res);
    MemoryManager::flush_current_thread_slab();
    assert_eq!(mm.used_bytes(), 0);

    // 3. Concurrent transfer_to stress test: 8 threads hold 1 MiB each (= 8 MiB total)
    //    and ping-pong transfer across 4 QueryBudgets + IoBuffer + BufferManager 2,000 times each.
    //    Peak EngineBudget.used_bytes MUST NEVER exceed exactly 8 MiB (zero transient doubling!).
    let stress_mm = test_manager(16 * 1024 * 1024, DEFAULT_THREAD_LOCAL_SLAB_BYTES);
    let targets = vec![
        stress_mm
            .create_query_budget(QueryId::new_v7(), Some(12 * 1024 * 1024))
            .unwrap(),
        stress_mm
            .create_query_budget(QueryId::new_v7(), Some(12 * 1024 * 1024))
            .unwrap(),
        stress_mm.pool_budget(BudgetDomain::IoBuffer).unwrap(),
        stress_mm.pool_budget(BudgetDomain::BufferManager).unwrap(),
    ];

    const THREADS: usize = 8;
    const CHUNK: usize = 1024 * 1024;
    const TOTAL_HELD: usize = THREADS * CHUNK;

    let initial_reservations: Vec<MemoryReservation> = (0..THREADS)
        .map(|i| targets[i % targets.len()].reserve(CHUNK).unwrap())
        .collect();
    assert_eq!(stress_mm.used_bytes(), TOTAL_HELD);
    assert_eq!(stress_mm.peak_used_bytes(), TOTAL_HELD);

    let barrier = Arc::new(Barrier::new(THREADS + 1));
    let done = Arc::new(AtomicBool::new(false));
    let mut joins = Vec::new();
    for (tid, mut reservation) in initial_reservations.into_iter().enumerate() {
        let ts = targets.clone();
        let b = Arc::clone(&barrier);
        joins.push(thread::spawn(move || {
            b.wait();
            for step in 0..2_000usize {
                let next = &ts[(tid + step + 1) % ts.len()];
                reservation.transfer_to(next).unwrap();
            }
            reservation
        }));
    }

    // Observer thread continuously asserts EngineBudget.used_bytes == TOTAL_HELD throughout transfers.
    let observer_mm = stress_mm.clone();
    let observer_done = Arc::clone(&done);
    let observer_barrier = Arc::clone(&barrier);
    let observer = thread::spawn(move || {
        observer_barrier.wait();
        while !observer_done.load(Ordering::Acquire) {
            assert_eq!(
                observer_mm.used_bytes(),
                TOTAL_HELD,
                "EngineBudget.used_bytes fluctuated during concurrent transfer_to"
            );
            thread::yield_now();
        }
    });

    let returned: Vec<MemoryReservation> = joins.into_iter().map(|j| j.join().unwrap()).collect();
    done.store(true, Ordering::Release);
    observer.join().unwrap();

    assert_eq!(stress_mm.used_bytes(), TOTAL_HELD);
    assert_eq!(
        stress_mm.peak_used_bytes(),
        TOTAL_HELD,
        "concurrent transfer_to caused transient memory spike above TOTAL_HELD"
    );
    drop(returned);
    MemoryManager::flush_current_thread_slab();
    assert_eq!(stress_mm.used_bytes(), 0);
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
    budget: Arc<brew_runtime::BudgetNode>,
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
    let wm = mm.watermarks();
    let soft_bytes = wm.soft_limit_bytes(limit);
    let spill_bytes = wm.spill_limit_bytes(limit);
    let hard_bytes = wm.hard_limit_bytes(limit);
    let headroom_bytes = wm.reserved_headroom_bytes(limit);
    assert_eq!(hard_bytes + headroom_bytes, limit);

    // 1. Verify strict 3-step soft reclaim ordering at >= 75%:
    //    register hooks in REVERSE order to prove MemoryManager enforces stage order.
    let hook_log = Arc::new(Mutex::new(Vec::new()));
    let buf_pool = mm.pool_budget(BudgetDomain::BufferManager).unwrap();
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
        .create_query_budget(QueryId::new_v7(), Some(limit))
        .unwrap();
    let q_a = mm
        .create_query_budget(QueryId::new_v7(), Some(limit))
        .unwrap();

    // Push into Soft (>= 75%): hooks must run ShrinkReadahead -> EvictBufferCache -> FlushWriteBuffers.
    let fill_to_soft = soft_bytes - mm.used_bytes() + 256 * 1024;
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
        let need_for_hard = spill_bytes - mm.used_bytes() + 64 * 1024;
        guard.try_grow(need_for_hard).unwrap();
    }
    assert_eq!(mm.pressure(), MemoryPressure::Hard);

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
    assert!(mm.used_bytes() <= hard_bytes);
    let snap = mm.metrics_snapshot();
    assert!(snap.spill_triggers_total >= 1);
    assert!(snap.spilled_bytes_total > 0);
    drop(_spill_guard);

    // 4. Fill right up to the exact 92% hard watermark (`Critical` pressure) and test:
    //    (a) Normal allocations are strictly rejected (even 1 byte) after bounded timeout;
    //    (b) AllocationPriority::CriticalCommit (`SYSTEM_RESERVED`) succeeds inside 8% ReservedHeadroom;
    //    (c) CriticalCommit itself cannot exceed 100% engine_limit_bytes.
    let gap_to_hard = hard_bytes - mm.used_bytes();
    if gap_to_hard > 0 {
        res_a.try_grow(gap_to_hard).unwrap();
    }
    assert_eq!(mm.used_bytes(), hard_bytes);
    assert_eq!(mm.pressure(), MemoryPressure::Critical);
    assert_eq!(mm.headroom_used_bytes(), 0);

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
        mm.used_bytes(),
        hard_bytes,
        "Normal allocation must NEVER encroach on 8% ReservedHeadroom"
    );

    // Privileged CriticalCommit / SYSTEM_RESERVED path succeeds inside the 8% ReservedHeadroom!
    let meta_pool = mm.pool_budget(BudgetDomain::MetaStore).unwrap();
    let mut crit = meta_pool
        .reserve_with_priority(headroom_bytes / 2, AllocationPriority::SYSTEM_RESERVED)
        .expect("CriticalCommit must be able to use 8% ReservedHeadroom");
    assert_eq!(mm.headroom_used_bytes(), headroom_bytes / 2);
    assert_eq!(mm.pressure(), MemoryPressure::Critical);

    // Normal allocation is still strictly rejected while CriticalCommit uses headroom.
    assert_eq!(
        q_a.reserve(1).unwrap_err().kind(),
        ErrorKind::ResourceExhausted
    );

    // CriticalCommit can consume up to the full remaining headroom (100% of EngineBudget),
    // but cannot exceed 100%.
    let remaining_headroom = limit - mm.used_bytes();
    crit.try_grow(remaining_headroom).unwrap();
    assert_eq!(mm.used_bytes(), limit);
    assert_eq!(mm.headroom_used_bytes(), headroom_bytes);
    assert_eq!(
        crit.try_grow(1).unwrap_err().kind(),
        ErrorKind::ResourceExhausted
    );

    // Clean up everything and verify exact zero ledger return.
    drop(crit);
    drop(_stubborn);
    drop(res_a);
    res_b.lock().unwrap().release();
    MemoryManager::flush_current_thread_slab();
    assert_eq!(mm.used_bytes(), 0);
    assert_eq!(mm.headroom_used_bytes(), 0);
    assert_eq!(mm.pressure(), MemoryPressure::Normal);
}

#[test]
fn per_query_budget_spill_reclaim_and_from_runtime_config() {
    let runtime_cfg = brew_runtime::RuntimeConfig::default();
    let mm = MemoryManager::from_runtime_config(&runtime_cfg).unwrap();
    assert_eq!(
        mm.limit_bytes(),
        runtime_cfg.memory_limit_bytes.as_usize().unwrap()
    );

    // Engine has 4 GiB, while this single QueryBudget has a tight 1 MiB ceiling.
    let qid = QueryId::new_v7();
    let qb = mm.create_query_budget(qid, Some(1024 * 1024)).unwrap();
    let held = Arc::new(Mutex::new(qb.reserve(800 * 1024).unwrap()));

    // Register a synchronous SpillHandle on this QueryBudget that frees 500 KiB on demand.
    struct SyncQuerySpill {
        held: Arc<Mutex<MemoryReservation>>,
        budget: Arc<brew_runtime::BudgetNode>,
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
    let guard = qb.register_spill_handle(Arc::new(SyncQuerySpill {
        held: Arc::clone(&held),
        budget: Arc::clone(&qb),
        calls: Arc::clone(&calls),
    }));

    // Requesting +500 KiB exceeds the 1 MiB per-query limit (800 KiB + 500 KiB = 1300 KiB),
    // triggers the local SpillHandle, frees 300 KiB, and succeeds on retry!
    let mut r2 = qb
        .reserve_or_reclaim(500 * 1024, Duration::from_millis(200))
        .expect("per-query spill must free enough bytes for retry to succeed");
    assert!(calls.load(Ordering::Acquire) >= 1);
    assert!(qb.used_bytes() <= 1024 * 1024);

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
    MemoryManager::flush_current_thread_slab();
    assert_eq!(qb.used_bytes(), 0);
    assert_eq!(mm.used_bytes(), 0);
}
