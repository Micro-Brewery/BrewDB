//! Exercise the public registration path against real runtime ledgers.
use std::alloc::Layout;
use std::sync::Arc;

use brew_common::{
    Counter, DatabaseId, MetricDescriptor, MetricKind, MetricUnit, MetricValue, MetricsRegistry,
    MetricsSnapshot, QueryId,
};
use brew_filesystem::{FileId, FileIdentity, LocalFileSystem};
#[cfg(feature = "keg")]
use brew_runtime::KegAllocator;
use brew_runtime::{
    Allocator, BlockId, BufferManager, IoManager, IoManagerConfig, IoPriority, MemoryManager,
    MemoryPool, TaskPriority, WorkerPool, WorkerPoolConfig,
};

fn value<'a>(
    snapshot: &'a MetricsSnapshot,
    name: &str,
    labels: &[(&str, &str)],
) -> &'a MetricValue {
    &snapshot
        .samples
        .iter()
        .find(|s| s.descriptor.name == name && s.descriptor.labels == labels)
        .unwrap_or_else(|| panic!("missing {name} {labels:?}"))
        .value
}

#[test]
fn ledger_domain_tracks_live_allocations() {
    let mut registry = MetricsRegistry::new();
    let mm = MemoryManager::new(Default::default(), usize::MAX).unwrap();
    mm.register_metrics(&mut registry).unwrap();
    let allocator = Allocator::new(mm.pool_tracker(MemoryPool::Ledger));
    let labels = &[("domain", "ledger")];
    let allocation = allocator
        .allocate(Layout::from_size_align(4096, 64).unwrap())
        .unwrap();
    assert_eq!(
        value(&registry.collect().unwrap(), "memory.used_bytes", labels),
        &MetricValue::Gauge(4096)
    );
    drop(allocation);
    assert_eq!(
        value(&registry.collect().unwrap(), "memory.used_bytes", labels),
        &MetricValue::Gauge(0)
    );
}

#[test]
fn service_registry_samples_the_shared_runtime_without_retaining_managers() {
    let mut registry = MetricsRegistry::new();
    let mm = MemoryManager::new(Default::default(), usize::MAX).unwrap();
    let weak = Arc::downgrade(&mm);
    let pool = WorkerPool::new(WorkerPoolConfig {
        threads: 1,
        ..Default::default()
    })
    .unwrap();
    let fs = LocalFileSystem::local(false, 4096).unwrap();
    let io = IoManager::new(
        IoManagerConfig {
            uring_enabled: false,
            posix_pool_threads: 1,
            ..Default::default()
        },
        &mm,
    )
    .unwrap();
    let cache = BufferManager::new(Default::default(), &mm).unwrap();
    mm.register_metrics(&mut registry).unwrap();
    pool.register_metrics(&mut registry).unwrap();
    fs.register_metrics(&mut registry).unwrap();
    io.register_metrics(&mut registry).unwrap();
    cache.register_metrics(&mut registry).unwrap();
    #[cfg(feature = "keg")]
    KegAllocator::register_metrics(&mut registry).unwrap();

    let descriptors: Vec<_> = registry.descriptors().cloned().collect();
    assert!(pool.register_metrics(&mut registry).is_err());
    assert!(mm.register_metrics(&mut registry).is_err());
    assert!(cache.register_metrics(&mut registry).is_err());
    assert!(fs.register_metrics(&mut registry).is_err());
    assert!(io.register_metrics(&mut registry).is_err());
    #[cfg(feature = "keg")]
    assert!(KegAllocator::register_metrics(&mut registry).is_err());
    assert!(registry.descriptors().eq(&descriptors));
    let before = registry.collect().unwrap();
    assert!(
        before
            .samples
            .iter()
            .map(|s| &s.descriptor)
            .eq(&descriptors)
    );
    assert_eq!(
        descriptors
            .iter()
            .filter(|d| d.name.starts_with("keg."))
            .count(),
        if cfg!(feature = "keg") { 6 } else { 0 }
    );
    let query = QueryId::new_v7();
    pool.submit_fn(query, TaskPriority::Interactive, |_| {})
        .unwrap();
    pool.shutdown_graceful();
    let db = DatabaseId::new_v7();
    let file = FileId::new_v7();
    let block = BlockId::new(db, file, 1, 0);
    let pin = cache.insert_and_pin(query, block, vec![5; 4096]).unwrap();
    let second = cache.pin(query, block).unwrap().unwrap();
    let path = std::env::temp_dir().join(format!("brew-metrics-{file}"));
    let handle = fs
        .open(
            path.to_str().unwrap(),
            brew_runtime::OpenPurpose::TempSpill
                .options(FileIdentity::new(db, file, 1))
                .with_direct_io(false),
        )
        .unwrap();
    io.write_at(&handle, 0, &[7; 512], IoPriority::Normal)
        .unwrap();
    let slice = io.read_range(&handle, 0, 200, IoPriority::Normal).unwrap();
    assert_eq!(slice.as_bytes(), &[7; 200]);
    drop((slice, handle));
    std::fs::remove_file(path).unwrap();
    // Return a large managed allocation to the mapping cache where supported.
    let layout = Layout::from_size_align(1 << 20, 4096).unwrap();
    drop(
        Allocator::new(mm.root_tracker().clone())
            .allocate(layout)
            .unwrap(),
    );
    let snap = registry.collect().unwrap();
    assert_eq!(
        value(&snap, "memory.used_bytes", &[("domain", "engine")]),
        &MetricValue::Gauge(mm.metrics_snapshot().root.managed.live_bytes as i128)
    );
    #[cfg(feature = "keg")]
    {
        let keg = KegAllocator::snapshot();
        assert_eq!(
            value(&snap, "keg.cached_bytes", &[]),
            &MetricValue::Gauge(keg.cached_bytes as i128)
        );
        assert_eq!(
            value(&snap, "keg.misses_total", &[]),
            &MetricValue::Counter(keg.misses_total)
        );
    }
    let worker = pool.metrics_snapshot();
    let io_snap = io.metrics_snapshot();
    let buffer = cache.metrics_snapshot();
    assert_eq!(worker.completed_total, 1);
    assert_eq!(
        value(&snap, "worker.completed_total", &[]),
        &MetricValue::Counter(worker.completed_total)
    );
    assert_eq!(
        value(&snap, "fs.opens_total", &[]),
        &MetricValue::Counter(fs.metrics_snapshot().opens_total)
    );
    assert_eq!(
        value(&snap, "buffer.hits_total", &[]),
        &MetricValue::Counter(buffer.hits_total)
    );
    assert_eq!(
        value(&snap, "buffer.pinned_bytes", &[]),
        &MetricValue::Gauge(buffer.pinned_bytes as i128)
    );
    assert_eq!(
        value(&snap, "io.logical_bytes_total", &[("operation", "read")]),
        &MetricValue::Counter(io_snap.logical_read_bytes_total)
    );
    assert_eq!(
        value(&snap, "io.backend_bytes_total", &[("operation", "write")]),
        &MetricValue::Counter(io_snap.backend_write_bytes_total)
    );
    assert_eq!(
        value(&before, "worker.completed_total", &[]),
        &MetricValue::Counter(0)
    );
    drop((pin, second, pool, fs, io, cache, mm));
    assert!(weak.upgrade().is_none());
    let remaining = registry.collect().unwrap();
    assert!(
        remaining
            .samples
            .iter()
            .map(|s| &s.descriptor)
            .eq(descriptors.iter().filter(|d| d.name.starts_with("keg.")))
    );
    assert!(registry.descriptors().eq(&descriptors));
}

#[test]
fn late_component_conflict_rejects_the_whole_batch() {
    let mut registry = MetricsRegistry::new();
    let counter = Counter::default();
    let last = MetricDescriptor::new(
        "fs.fadvise_dontneed_total",
        "DONTNEED hints",
        MetricKind::Counter,
        MetricUnit::Count,
    );
    registry.register_counter(last.clone(), &counter).unwrap();
    let fs = LocalFileSystem::local(false, 4096).unwrap();
    assert!(fs.register_metrics(&mut registry).is_err());
    assert!(registry.descriptors().eq([&last]));
    counter.add(7);
    let snapshot = registry.collect().unwrap();
    assert_eq!(snapshot.samples.len(), 1);
    assert_eq!(value(&snapshot, last.name, &[]), &MetricValue::Counter(7));
}

#[test]
fn memory_metrics_preserve_slabs_managed_capacity_and_transfer_attribution() {
    let mm = MemoryManager::new(Default::default(), usize::MAX).unwrap();
    let mut registry = MetricsRegistry::new();
    mm.register_metrics(&mut registry).unwrap();
    let q = mm.create_query_tracker(QueryId::new_v7(), None).unwrap();
    let mut block = Allocator::new(q)
        .for_operator()
        .allocate(Layout::new::<[u8; 64]>())
        .unwrap();
    let s = registry.collect().unwrap();
    let engine = [("domain", "engine")];
    let queries = [("domain", "queries")];
    let managed = mm.metrics_snapshot().root;
    assert!(managed.reserved_bytes > managed.managed.live_bytes);
    assert_eq!(
        value(&s, "memory.reserved_bytes", &engine),
        &MetricValue::Gauge(managed.reserved_bytes as i128)
    );
    assert_eq!(
        value(&s, "memory.used_bytes", &queries),
        &MetricValue::Gauge(64)
    );
    block
        .transfer_to(&mm.pool_tracker(MemoryPool::IoBuffer))
        .unwrap();
    let moved = registry.collect().unwrap();
    assert_eq!(
        value(&moved, "memory.used_bytes", &queries),
        &MetricValue::Gauge(0)
    );
    assert_eq!(
        value(&moved, "memory.transferred_out_bytes_total", &queries),
        &MetricValue::Counter(64)
    );
    assert_eq!(
        value(&moved, "memory.used_bytes", &[("domain", "io_buffer")]),
        &MetricValue::Gauge(64)
    );
    assert_eq!(
        value(&moved, "memory.used_bytes", &engine),
        &MetricValue::Gauge(64)
    );
    drop(block);
    brew_runtime::flush_current_thread_slab();
    let after = registry.collect().unwrap();
    assert_eq!(
        value(&after, "memory.reserved_bytes", &engine),
        &MetricValue::Gauge(0)
    );
    assert_eq!(
        value(&after, "memory.freed_bytes_total", &engine),
        &MetricValue::Counter(64)
    );
    assert_eq!(
        value(&after, "memory.peak_reserved_bytes", &engine),
        &MetricValue::Gauge(managed.peak_reserved_bytes as i128)
    );
}
