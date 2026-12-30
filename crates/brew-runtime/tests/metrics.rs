//! Exercise the public registration path against real runtime ledgers.
use std::alloc::Layout;
use std::sync::Arc;

use brew_common::{DatabaseId, MetricValue, MetricsRegistry, MetricsSnapshot, QueryId};
use brew_runtime::{
    Allocator, BlockId, BufferManager, FileId, FileIdentity, FileOpenOptions, FileSystem,
    IoManager, IoManagerConfig, IoPriority, MemoryManager, MemoryPool, TaskPriority, WorkerPool,
    WorkerPoolConfig,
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
fn managers_share_one_sampling_pass_without_extending_worker_lifetimes() {
    let mut registry = MetricsRegistry::new();
    let mm = MemoryManager::new(Default::default(), usize::MAX).unwrap();
    let weak = Arc::downgrade(&mm);
    let pool = WorkerPool::new(WorkerPoolConfig {
        threads: 1,
        ..Default::default()
    })
    .unwrap();
    let fs = FileSystem::local(false, 4096).unwrap();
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
    let count = registry.descriptors().count();
    assert!(mm.register_metrics(&mut registry).is_err());
    assert_eq!(registry.descriptors().count(), count);
    let before = registry.collect().unwrap();
    assert_eq!(before.samples.len(), count);
    assert!(
        !before
            .samples
            .iter()
            .any(|s| s.descriptor.name.starts_with("keg."))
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
            FileOpenOptions::temp_spill(FileIdentity::new(db, file, 1)).with_direct_io(false),
        )
        .unwrap();
    io.write_at(&handle, 0, &[7; 512], IoPriority::Normal)
        .unwrap();
    let slice = io.read_range(&handle, 0, 200, IoPriority::Normal).unwrap();
    assert_eq!(slice.as_bytes(), &[7; 200]);
    drop((slice, handle));
    std::fs::remove_file(path).unwrap();
    let snap = registry.collect().unwrap();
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
    assert!(registry.collect().unwrap().samples.is_empty());
    assert_eq!(registry.descriptors().count(), count);
}

#[test]
fn separate_engines_preserve_slabs_managed_capacity_and_transfer_attribution() {
    let a = MemoryManager::new(Default::default(), usize::MAX).unwrap();
    let b = MemoryManager::new(Default::default(), usize::MAX).unwrap();
    let mut left = MetricsRegistry::new();
    let mut right = MetricsRegistry::new();
    a.register_metrics(&mut left).unwrap();
    b.register_metrics(&mut right).unwrap();
    let q = a.create_query_tracker(QueryId::new_v7(), None).unwrap();
    let mut block = Allocator::new(q)
        .for_operator()
        .allocate(Layout::new::<[u8; 64]>())
        .unwrap();
    let s = left.collect().unwrap();
    let engine = [("domain", "engine")];
    let queries = [("domain", "queries")];
    let managed = a.metrics_snapshot().root;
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
        .transfer_to(&a.pool_tracker(MemoryPool::IoBuffer))
        .unwrap();
    let moved = left.collect().unwrap();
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
    assert_eq!(
        value(&right.collect().unwrap(), "memory.used_bytes", &engine),
        &MetricValue::Gauge(0)
    );
    drop(block);
    brew_runtime::flush_current_thread_slab();
    let after = left.collect().unwrap();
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
