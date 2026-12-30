//! The executable uses the host process allocator so only the direct managed
//! allocations below can change Keg's process-wide cache.
#![cfg(all(
    feature = "keg",
    target_os = "linux",
    any(target_arch = "x86_64", target_arch = "aarch64")
))]

use std::alloc::Layout;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Barrier, Mutex};
use std::thread;
use std::time::Duration;

use brew_common::{ByteSize, QueryId};
use brew_runtime::{
    Allocation, Allocator, KegAllocator, MemoryManager, MemoryManagerConfig, MemoryPressure,
    ReclaimRequest, SoftReclaimHook, SoftReclaimStage, SpillHandle,
};

static SERIAL: Mutex<()> = Mutex::new(());
const MIB: usize = 1 << 20;

fn engine() -> Arc<MemoryManager> {
    MemoryManager::new(
        MemoryManagerConfig {
            limit_bytes: ByteSize::from_bytes(100 * MIB as u64),
            thread_slab_bytes: ByteSize::from_bytes(1),
            ..Default::default()
        },
        usize::MAX,
    )
    .unwrap()
}

fn block(engine: &MemoryManager, size: usize) -> Allocation {
    Allocator::new(engine.root_tracker().clone())
        .allocate(Layout::from_size_align(size, 4096).unwrap())
        .unwrap()
}

#[test]
fn trim_counts_only_free_pages_and_preserves_live_neighbors() {
    let _guard = SERIAL.lock().unwrap();
    KegAllocator::purge();
    let mm = engine();
    let before = KegAllocator::snapshot();
    drop(block(&mm, 4 * MIB));
    let mut live = block(&mm, MIB);
    live.as_mut_slice().fill(42);
    let stats = KegAllocator::snapshot();
    assert_eq!(stats.cached_bytes, 3 * MIB);
    assert_eq!(stats.cached_ranges, 1);
    assert_eq!(stats.hits_total - before.hits_total, 1);
    assert_eq!(stats.misses_total - before.misses_total, 1);
    assert_eq!(KegAllocator::trim(0), 0);
    assert_eq!(KegAllocator::snapshot(), stats);
    let page = KegAllocator::trim(1);
    assert!(matches!(page, 4096 | 16384 | 65536));
    assert_eq!(KegAllocator::cached_bytes(), 3 * MIB - page);
    assert_eq!(KegAllocator::trim(usize::MAX), 3 * MIB - page);
    assert_eq!(KegAllocator::purge(), 0);
    let trimmed = KegAllocator::snapshot();
    assert_eq!(
        trimmed.trimmed_bytes_total - stats.trimmed_bytes_total,
        (3 * MIB) as u64
    );
    assert_eq!(trimmed.cached_ranges, 0);
    assert_eq!(trimmed.unmap_failures_total, before.unmap_failures_total);
    assert_eq!(mm.root_tracker().reserved_bytes(), MIB);
    assert!(live.as_slice().iter().all(|&x| x == 42));
    drop(live);
    assert_eq!(KegAllocator::purge(), MIB);
}

#[derive(Default)]
struct Spill(AtomicUsize);
impl SpillHandle for Spill {
    fn spillable_bytes(&self) -> usize {
        50 * MIB
    }
    fn request_reclaim(&self, r: ReclaimRequest) {
        self.0.fetch_add(r.target_bytes, Ordering::Relaxed);
    }
}

#[test]
fn one_engine_can_trim_shared_pages_without_releasing_another_engines_budget() {
    let _guard = SERIAL.lock().unwrap();
    KegAllocator::purge();
    let a = engine();
    let b = engine();
    let live = block(&b, MIB);
    drop(block(&b, 16 * MIB));
    let other = b.metrics_snapshot();
    let q = a.create_query_tracker(QueryId::new_v7(), None).unwrap();
    let spill = Arc::new(Spill::default());
    let _registration = q.register_spill_handle(spill.clone());
    let mut credit = q.reserve(74 * MIB).unwrap();
    assert_eq!(KegAllocator::cached_bytes(), 16 * MIB);
    credit.try_grow(MIB).unwrap();
    assert_eq!(a.pressure(), MemoryPressure::Reclaim);
    assert_eq!(KegAllocator::cached_bytes(), 15 * MIB);
    credit.try_grow(10 * MIB).unwrap();
    assert_eq!(a.pressure(), MemoryPressure::Spill);
    assert_eq!(KegAllocator::cached_bytes(), 0);
    assert_eq!(spill.0.load(Ordering::Relaxed), 10 * MIB);
    assert_eq!(a.metrics_snapshot().reclaimed_bytes_total, 0);
    assert_eq!(b.metrics_snapshot(), other);
    drop(block(&b, MIB));
    credit.try_grow(7 * MIB).unwrap();
    assert_eq!(a.pressure(), MemoryPressure::Critical);
    assert_eq!(KegAllocator::cached_bytes(), 0);
    assert_eq!(a.root_tracker().reserved_bytes(), 92 * MIB);
    assert_eq!(b.root_tracker().reserved_bytes(), MIB);
    assert!(live.as_slice().iter().all(|&x| x == 0));
    drop(live);
    KegAllocator::purge();
}

struct FreeOnReclaim(Mutex<Option<Allocation>>);
impl SoftReclaimHook for FreeOnReclaim {
    fn stage(&self) -> SoftReclaimStage {
        SoftReclaimStage::EvictBufferCache
    }
    fn reclaim(&self, _: usize) -> usize {
        self.0.lock().unwrap().take().map_or(0, |b| b.capacity())
    }
}

#[test]
fn root_denial_and_synchronous_reclaim_clear_both_batches() {
    let _guard = SERIAL.lock().unwrap();
    KegAllocator::purge();
    let mm = engine();
    let buffer = block(&mm, 4 * MIB);
    drop(block(&mm, 2 * MIB));
    let credit = mm.root_tracker().reserve(70 * MIB).unwrap();
    let start = KegAllocator::snapshot();
    // 74% to 93% skips successful admission at every pressure boundary.
    assert!(mm.root_tracker().reserve(19 * MIB).is_err());
    assert_eq!(KegAllocator::cached_bytes(), 0);
    assert_eq!(mm.metrics_snapshot().reclaimed_bytes_total, 0);
    let _guard = mm.register_soft_reclaim_hook(Arc::new(FreeOnReclaim(Mutex::new(Some(buffer)))));
    let admitted = mm
        .root_tracker()
        .reserve_or_reclaim(19 * MIB, Duration::ZERO)
        .unwrap();
    assert_eq!(KegAllocator::cached_bytes(), 0);
    assert_eq!(
        KegAllocator::snapshot().trimmed_bytes_total - start.trimmed_bytes_total,
        (6 * MIB) as u64
    );
    assert_eq!(
        mm.metrics_snapshot().reclaimed_bytes_total,
        (4 * MIB) as u64
    );
    assert_eq!(mm.root_tracker().reserved_bytes(), 89 * MIB);
    drop((admitted, credit));
    assert_eq!(mm.root_tracker().reserved_bytes(), 0);
}

#[test]
fn concurrent_allocation_resize_trim_and_purge_never_touch_live_blocks() {
    let _guard = SERIAL.lock().unwrap();
    KegAllocator::purge();
    let mm = engine();
    let before = KegAllocator::snapshot();
    let barrier = Barrier::new(5);
    thread::scope(|scope| {
        for id in 1..=4 {
            let mm = &mm;
            let barrier = &barrier;
            scope.spawn(move || {
                barrier.wait();
                for _ in 0..128 {
                    let mut b = block(mm, MIB / 4);
                    assert!(b.as_slice().iter().all(|&x| x == 0));
                    b.as_mut_slice().fill(id);
                    b.resize(MIB / 2).unwrap();
                    assert!(b.as_slice()[..MIB / 4].iter().all(|&x| x == id));
                    assert!(b.as_slice()[MIB / 4..].iter().all(|&x| x == 0));
                }
            });
        }
        barrier.wait();
        for i in 0..512 {
            if i % 8 == 0 {
                KegAllocator::purge();
            } else {
                KegAllocator::trim(MIB / 4);
            }
            let s = KegAllocator::snapshot();
            assert!(s.cached_ranges <= 256 && s.cached_bytes <= 256 * MIB);
            thread::yield_now();
        }
    });
    KegAllocator::purge();
    let after = KegAllocator::snapshot();
    assert_eq!(after.cached_bytes, 0);
    assert_eq!(after.unmap_failures_total, before.unmap_failures_total);
    assert_eq!(
        after.hits_total - before.hits_total + after.misses_total - before.misses_total,
        512
    );
    assert_eq!(mm.root_tracker().reserved_bytes(), 0);
    assert_eq!(mm.root_tracker().allocation_stats().live_bytes, 0);
}

#[test]
fn speculative_slab_refill_is_not_a_hard_denial() {
    let _guard = SERIAL.lock().unwrap();
    KegAllocator::purge();
    let mm = MemoryManager::new(
        MemoryManagerConfig {
            limit_bytes: ByteSize::from_bytes(100 * MIB as u64),
            thread_slab_bytes: ByteSize::from_bytes(512 * 1024),
            ..Default::default()
        },
        usize::MAX,
    )
    .unwrap();
    drop(block(&mm, 2 * MIB));
    let mut credit = mm.root_tracker().reserve(75 * MIB - 1).unwrap();
    credit.try_grow(1).unwrap();
    assert_eq!(mm.pressure(), MemoryPressure::Reclaim);
    assert!(matches!(
        2 * MIB - KegAllocator::cached_bytes(),
        4096 | 16384 | 65536
    ));
    drop(credit);
    brew_runtime::flush_current_thread_slab();
    assert_eq!(mm.root_tracker().reserved_bytes(), 0);
    KegAllocator::purge();
}

#[test]
fn process_metrics_match_one_cache_snapshot_without_engine_registration() {
    use brew_common::{
        MetricValue::{Counter, Gauge},
        MetricsRegistry,
    };
    let _guard = SERIAL.lock().unwrap();
    KegAllocator::purge();
    let mut registry = MetricsRegistry::new();
    KegAllocator::register_metrics(&mut registry).unwrap();
    assert!(KegAllocator::register_metrics(&mut registry).is_err());
    let mm = engine();
    drop(block(&mm, 2 * MIB));
    drop(block(&mm, MIB));
    KegAllocator::trim(MIB);
    drop(mm);
    let s = KegAllocator::snapshot();
    let samples = registry.collect().unwrap().samples;
    let expected = [
        ("keg.cached_bytes", Gauge(s.cached_bytes as i128)),
        ("keg.cached_ranges", Gauge(s.cached_ranges as i128)),
        ("keg.hits_total", Counter(s.hits_total)),
        ("keg.misses_total", Counter(s.misses_total)),
        ("keg.trimmed_bytes_total", Counter(s.trimmed_bytes_total)),
        ("keg.unmap_failures_total", Counter(s.unmap_failures_total)),
    ];
    assert_eq!(samples.len(), expected.len());
    for (name, value) in expected {
        let sample = samples.iter().find(|s| s.descriptor.name == name).unwrap();
        assert_eq!(sample.value, value);
    }
    KegAllocator::purge();
}
