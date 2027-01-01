//! Acceptance tests for sharded S3-FIFO `BufferManager` and `CachedBlockPin`.
//!
//! Covers `docs/zh/design/runtime.md` §5 and §8 (#5 S3-FIFO scan resistance vs LRU,
//! #6 per-`QueryId` deduplicated pin cap, `MemoryManager` soft-reclaim linkage,
//! single-flight coalescing, and `IoManager` integration).

use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Barrier};
use std::thread;
use std::time::Duration;

use brew_common::{ByteSize, ErrorKind, QueryId, Ratio};
use brew_filesystem::{FileId, FileIdentity, LocalFileSystem};
use brew_runtime::{
    AllocationPriority, BlockId, BufferManager, BufferManagerConfig, IoManager, IoManagerConfig,
    IoPriority, MemoryManager, MemoryManagerConfig,
};

fn assert_send_sync_static<T: Send + Sync + 'static>() {}

/// Minimal textbook LRU reference baseline for apples-to-apples scan-pollution comparison (`runtime.md` §8 #5).
struct ReferenceLru {
    cap_blocks: usize,
    order: VecDeque<BlockId>,
    present: HashMap<BlockId, ()>,
}

impl ReferenceLru {
    fn new(cap_blocks: usize) -> Self {
        Self {
            cap_blocks,
            order: VecDeque::with_capacity(cap_blocks + 1),
            present: HashMap::with_capacity(cap_blocks + 1),
        }
    }

    fn access(&mut self, id: BlockId) -> bool {
        if self.present.contains_key(&id) {
            if let Some(pos) = self.order.iter().position(|&x| x == id) {
                self.order.remove(pos);
            }
            self.order.push_back(id);
            true
        } else {
            if self.present.len() >= self.cap_blocks
                && let Some(evicted) = self.order.pop_front()
            {
                self.present.remove(&evicted);
            }
            self.order.push_back(id);
            self.present.insert(id, ());
            false
        }
    }
}

#[test]
fn cached_block_pin_contract_is_send_sync_static_and_address_stable() {
    assert_send_sync_static::<brew_runtime::CachedBlockPin>();

    let mm = MemoryManager::new(
        MemoryManagerConfig {
            limit_bytes: ByteSize::from_bytes(64 * 1024 * 1024),
            ..MemoryManagerConfig::default()
        },
        usize::MAX,
    )
    .unwrap();
    let bm = BufferManager::new(
        BufferManagerConfig {
            capacity_bytes: ByteSize::from_bytes((16 * 1024 * 1024) as u64),
            shards: 64,
            s3fifo_small_ratio: Ratio::new(0.10).unwrap(),
            max_query_pin_bytes: ByteSize::from_bytes((8 * 1024 * 1024) as u64),
        },
        &mm,
    )
    .unwrap();

    let qid = QueryId::new_v7();
    let bid = BlockId::new(FileIdentity::new(FileId::new_v7(), 7), 42);
    assert_eq!(bid.version_tag(), 7);

    let payload = vec![0xABu8; 4096];
    let pin1 = bm.insert_and_pin(qid, bid, payload.clone()).unwrap();
    assert_eq!(pin1.block_id(), bid);
    assert_eq!(pin1.len(), 4096);
    assert!(!pin1.is_empty());
    assert_eq!(pin1.as_bytes(), payload.as_slice());
    assert_eq!(pin1.as_ref(), payload.as_slice());

    let addr1 = pin1.as_bytes().as_ptr() as usize;
    let pin2 = bm.pin(qid, bid).unwrap().expect("block must hit");
    let addr2 = pin2.as_bytes().as_ptr() as usize;
    assert_eq!(
        addr1, addr2,
        "CachedBlockPin underlying byte slice address must remain constant across pins"
    );

    // Move pin across thread boundary to validate `Send + 'static` in practice.
    let handle = thread::spawn(move || {
        assert_eq!(pin1.as_bytes().as_ptr() as usize, addr1);
        assert_eq!(pin1.as_bytes()[0], 0xAB);
    });
    handle.join().unwrap();
    drop(pin2);
    assert_eq!(bm.query_pinned_bytes(qid), 0);
}

#[test]
fn s3fifo_resists_5x_cold_scan_pollution_compared_to_lru() {
    // 64 shards * 10 blocks/shard = 640 blocks total (each 4 KiB = 2.5 MiB total cache).
    // Small queue = 10% (1 block/shard), Main queue = 90% (9 blocks/shard).
    let shards = 64usize;
    let block_size = 4096usize;
    let cache_blocks = shards * 10; // 640 blocks
    let capacity_bytes = cache_blocks * block_size;

    let mm = MemoryManager::new(
        MemoryManagerConfig {
            limit_bytes: ByteSize::from_bytes(64 * 1024 * 1024),
            ..MemoryManagerConfig::default()
        },
        usize::MAX,
    )
    .unwrap();
    let bm = BufferManager::new(
        BufferManagerConfig {
            capacity_bytes: ByteSize::from_bytes(capacity_bytes as u64),
            shards,
            s3fifo_small_ratio: Ratio::new(0.10).unwrap(),
            max_query_pin_bytes: ByteSize::from_bytes((16 * 1024 * 1024) as u64),
        },
        &mm,
    )
    .unwrap();

    let mut lru = ReferenceLru::new(cache_blocks);

    let hot_file = FileId::new_v7();
    let cold_file = FileId::new_v7();
    let qid = QueryId::new_v7();

    // Hot working set = 60% of cache capacity (384 blocks).
    let hot_count = (cache_blocks * 60) / 100;
    let hot_ids: Vec<BlockId> = (0..hot_count as u32)
        .map(|i| BlockId::new(FileIdentity::new(hot_file, 1), i))
        .collect();

    // Cold one-hit sequential scan = 5x cache capacity (3200 unique blocks).
    let cold_count = cache_blocks * 5;
    let cold_ids: Vec<BlockId> = (0..cold_count as u32)
        .map(|i| BlockId::new(FileIdentity::new(cold_file, 1), i))
        .collect();

    // Phase 1: Warm hot working set (3 touches each so hot blocks promote into Main with freq > 0).
    for _pass in 0..3 {
        for &bid in &hot_ids {
            let _pin = bm
                .pin_or_load(qid, bid, || Ok(vec![0x11u8; block_size]))
                .unwrap();
            let _ = lru.access(bid);
        }
    }

    // Phase 2: Execute 5x sequential one-hit cold scan while interleaved with occasional hot probes.
    let mut s3_during_hot_hits = 0usize;
    let mut lru_during_hot_hits = 0usize;
    let mut during_probes = 0usize;

    for (idx, &cold_bid) in cold_ids.iter().enumerate() {
        let _cold_pin = bm
            .pin_or_load(qid, cold_bid, || Ok(vec![0x22u8; block_size]))
            .unwrap();
        let _ = lru.access(cold_bid);

        if idx % 32 == 31 {
            let probe_id = hot_ids[(idx / 32) % hot_ids.len()];
            during_probes += 1;
            if bm.pin(qid, probe_id).unwrap().is_some() {
                s3_during_hot_hits += 1;
            }
            if lru.access(probe_id) {
                lru_during_hot_hits += 1;
            }
        }
    }

    // Phase 3: Measure post-scan retention of the entire 60% hot working set.
    let mut s3_post_hits = 0usize;
    let mut lru_post_hits = 0usize;
    for &bid in &hot_ids {
        if bm.pin(qid, bid).unwrap().is_some() {
            s3_post_hits += 1;
        }
        if lru.access(bid) {
            lru_post_hits += 1;
        }
    }

    let s3_post_rate = (s3_post_hits as f64) / (hot_count as f64);
    let lru_post_rate = (lru_post_hits as f64) / (hot_count as f64);
    let s3_during_rate = (s3_during_hot_hits as f64) / (during_probes as f64);
    let lru_during_rate = (lru_during_hot_hits as f64) / (during_probes as f64);

    let snap = bm.metrics_snapshot();
    eprintln!(
        "[S3-FIFO vs LRU 5x cold scan] S3-FIFO post-scan hot hit rate={:.1}% ({}/{}), during-scan={:.1}%; \
         LRU post-scan hot hit rate={:.1}% ({}/{}), during-scan={:.1}%; \
         promotions={}, evictions={}, ghost_entries={}",
        s3_post_rate * 100.0,
        s3_post_hits,
        hot_count,
        s3_during_rate * 100.0,
        lru_post_rate * 100.0,
        lru_post_hits,
        hot_count,
        lru_during_rate * 100.0,
        snap.promotions_total,
        snap.evictions_total,
        snap.ghost_entries
    );

    assert!(
        s3_post_rate >= 0.80,
        "S3-FIFO must retain >= 80% of hot working set after 5x cold scan, got {:.1}%",
        s3_post_rate * 100.0
    );
    assert!(
        lru_post_rate <= 0.05,
        "LRU baseline expected near-0% hit rate after 5x cold scan, got {:.1}%",
        lru_post_rate * 100.0
    );
    assert!(
        s3_post_rate > lru_post_rate + 0.70,
        "S3-FIFO ({:.1}%) must dramatically outperform LRU ({:.1}%)",
        s3_post_rate * 100.0,
        lru_post_rate * 100.0
    );
    assert!(s3_during_rate > lru_during_rate + 0.50);
    assert!(snap.promotions_total > 0);
    assert!(snap.evictions_total > 0);
    assert!(snap.ghost_entries > 0);
    assert_eq!(snap.pinned_bytes, 0);
    assert!(snap.resident_bytes <= capacity_bytes);
}

#[test]
fn per_query_deduplicated_pin_cap_and_pinned_eviction_protection() {
    // Exact scenario from `runtime.md` §8 #6:
    // - Per-query pin ceiling = 12 MiB
    // - Block 1 = 8 MiB, Block 2 = 8 MiB
    // - Query A pins Block 1 twice, Query B pins Block 1 once
    // - Engine buffer memory accounts 8 MiB once; both A and B report 8 MiB pinned
    // - Query A tries to pin Block 2 (8 MiB) -> exceeds 12 MiB -> rejected with ResourceExhausted (SQLSTATE 53200)
    // - Query B is unaffected
    // - A drops 1st pin -> still 8 MiB; A drops 2nd pin -> 0; B still reads Block 1; pinned block cannot be evicted
    // - B drops pin -> reclaim evicts Block 1 -> Engine buffer pool returns to 0.
    const MIB: usize = 1024 * 1024;
    let mm = MemoryManager::new(
        MemoryManagerConfig {
            limit_bytes: ByteSize::from_bytes((256 * MIB) as u64),
            ..MemoryManagerConfig::default()
        },
        usize::MAX,
    )
    .unwrap();
    let bm = BufferManager::new(
        BufferManagerConfig {
            capacity_bytes: ByteSize::from_bytes((64 * MIB) as u64),
            shards: 64,
            s3fifo_small_ratio: Ratio::new(0.10).unwrap(),
            max_query_pin_bytes: ByteSize::from_bytes((12 * MIB) as u64),
        },
        &mm,
    )
    .unwrap();

    let file_id = FileId::new_v7();
    let b1 = BlockId::new(FileIdentity::new(file_id, 1), 0);
    let b2 = BlockId::new(FileIdentity::new(file_id, 1), 1);

    let q_a = QueryId::new_v7();
    let q_b = QueryId::new_v7();

    let pin_a1 = bm.insert_and_pin(q_a, b1, vec![0xAAu8; 8 * MIB]).unwrap();
    let pin_a2 = bm.pin(q_a, b1).unwrap().expect("b1 must hit for Query A");
    let pin_b1 = bm.pin(q_b, b1).unwrap().expect("b1 must hit for Query B");

    // Shared block counted once in Engine & BufferManager pool.
    let buf_pool = mm.pool_tracker(brew_runtime::MemoryPool::BufferManager);
    assert_eq!(buf_pool.reserved_bytes(), 8 * MIB);
    assert_eq!(bm.query_pinned_bytes(q_a), 8 * MIB);
    assert_eq!(bm.query_pinned_bytes(q_b), 8 * MIB);
    assert_eq!(bm.metrics_snapshot().pinned_bytes, 8 * MIB);

    // Query A cannot pin a second 8 MiB block (8 + 8 = 16 MiB > 12 MiB cap).
    let err = bm
        .insert_and_pin(q_a, b2, vec![0xBBu8; 8 * MIB])
        .expect_err("exceeding 12 MiB per-query pin cap must fail");
    assert_eq!(err.kind(), ErrorKind::ResourceExhausted);
    assert_eq!(err.sqlstate(), "53200");
    assert_eq!(err.metadata().query_id, Some(q_a));
    assert_eq!(bm.query_pinned_bytes(q_a), 8 * MIB);
    assert!(bm.metrics_snapshot().query_pin_rejects_total >= 1);

    // Query A dropping 1st pin keeps deduplicated pinned bytes at 8 MiB.
    drop(pin_a1);
    assert_eq!(bm.query_pinned_bytes(q_a), 8 * MIB);
    assert_eq!(bm.query_pinned_bytes(q_b), 8 * MIB);

    // Query A dropping 2nd pin zeroes Query A's pinned bytes; Query B still holds b1 safely.
    drop(pin_a2);
    assert_eq!(bm.query_pinned_bytes(q_a), 0);
    assert_eq!(bm.query_pinned_bytes(q_b), 8 * MIB);
    assert_eq!(pin_b1.as_bytes()[0], 0xAA);

    // Now Query A (at 0 pinned bytes) CAN pin b2 (8 MiB <= 12 MiB) without interfering with B!
    let pin_a_b2 = bm
        .pin_or_load(q_a, b2, || Ok(vec![0xBBu8; 8 * MIB]))
        .unwrap();
    assert_eq!(bm.query_pinned_bytes(q_a), 8 * MIB);
    drop(pin_a_b2);
    assert_eq!(bm.query_pinned_bytes(q_a), 0);

    // Evicting unpinned blocks frees b2 while strictly refusing to evict pinned b1!
    let freed_while_b_pinned = bm.reclaim_unpinned(64 * MIB);
    assert_eq!(freed_while_b_pinned, 8 * MIB); // b2 evicted; b1 protected!
    assert_eq!(bm.metrics_snapshot().resident_blocks, 1);
    assert_eq!(bm.metrics_snapshot().pinned_bytes, 8 * MIB);
    assert_eq!(pin_b1.as_bytes()[0], 0xAA);
    assert!(
        !bm.invalidate(b1),
        "invalidate must not remove pinned block"
    );

    // Once B unpins b1, reclaim frees b1 and Engine buffer pool returns to exactly 0.
    drop(pin_b1);
    assert_eq!(bm.query_pinned_bytes(q_b), 0);
    assert_eq!(bm.metrics_snapshot().pinned_bytes, 0);

    let freed_after_unpin = bm.reclaim_unpinned(64 * MIB);
    assert_eq!(freed_after_unpin, 8 * MIB);
    brew_runtime::flush_current_thread_slab();
    assert_eq!(bm.metrics_snapshot().resident_bytes, 0);
    assert_eq!(buf_pool.reserved_bytes(), 0);
}

#[test]
fn buffer_manager_memory_manager_soft_reclaim_evicts_unpinned_and_keeps_pinned() {
    // Engine limit = 10 MiB, soft = 75% (7.5 MiB), spill = 85% (8.5 MiB), hard = 92% (9.2 MiB).
    const KIB: usize = 1024;
    let engine_limit = 10 * 1024 * KIB;
    let mm = MemoryManager::new(
        MemoryManagerConfig {
            limit_bytes: ByteSize::from_bytes((engine_limit) as u64),
            thread_slab_bytes: ByteSize::from_bytes((64 * KIB) as u64),
            default_query_limit_bytes: ByteSize::from_bytes((8 * 1024 * KIB) as u64),
            reclaim_timeout_ms: 500,
            ..Default::default()
        },
        usize::MAX,
    )
    .unwrap();

    let bm = BufferManager::new(
        BufferManagerConfig {
            capacity_bytes: ByteSize::from_bytes((16 * 1024 * KIB) as u64),
            shards: 64,
            s3fifo_small_ratio: Ratio::new(0.10).unwrap(),
            max_query_pin_bytes: ByteSize::from_bytes((4 * 1024 * KIB) as u64),
        },
        &mm,
    )
    .unwrap();

    let file_id = FileId::new_v7();
    let q_cache = QueryId::new_v7();

    // Pin 1 MiB (16 blocks of 64 KiB) permanently during test.
    let mut held_pins = Vec::new();
    for i in 0..16u32 {
        let bid = BlockId::new(FileIdentity::new(file_id, 1), i);
        held_pins.push(
            bm.insert_and_pin(q_cache, bid, vec![0x55u8; 64 * KIB])
                .unwrap(),
        );
    }

    // Load 5 MiB (80 blocks of 64 KiB) and unpin them so they are reclaimable.
    for i in 16..96u32 {
        let bid = BlockId::new(FileIdentity::new(file_id, 1), i);
        let pin = bm
            .insert_and_pin(q_cache, bid, vec![0x77u8; 64 * KIB])
            .unwrap();
        drop(pin);
    }

    let before = bm.metrics_snapshot();
    assert!(
        before.resident_bytes >= 5 * 1024 * KIB,
        "expected >= 5 MiB resident before soft reclaim, got {}",
        before.resident_bytes
    );
    assert_eq!(before.pinned_bytes, 1024 * KIB);

    // Another query reserves 5 MiB via `reserve_or_reclaim`:
    // 6 MiB + 5 MiB = 11 MiB > 9.2 MiB hard limit, so MemoryManager invokes BufferManager's
    // registered `SoftReclaimHook` (EvictBufferCache) to evict unpinned blocks and succeed!
    let q_grow = QueryId::new_v7();
    let q_budget = mm
        .create_query_tracker(q_grow, Some(6 * 1024 * KIB))
        .unwrap();
    let res = q_budget
        .reserve_or_reclaim(5 * 1024 * KIB, Duration::from_millis(500))
        .expect("SoftReclaimHook must evict unpinned cache blocks so query reservation succeeds");
    assert_eq!(res.reserved_bytes(), 5 * 1024 * KIB);

    let after = bm.metrics_snapshot();
    assert!(
        after.soft_reclaimed_bytes_total > 0,
        "SoftReclaimHook must record reclaimed bytes"
    );
    assert!(
        after.resident_bytes < before.resident_bytes,
        "unpinned cache blocks must have been evicted under memory pressure"
    );
    assert_eq!(
        after.pinned_bytes,
        1024 * KIB,
        "all 4 pinned blocks must survive SoftReclaimHook intact"
    );
    for pin in &held_pins {
        assert_eq!(pin.as_bytes()[0], 0x55);
    }

    drop(res);
    drop(held_pins);
    // Clean up remaining blocks and verify critical commit headroom works too.
    let _ = bm.reclaim_unpinned(usize::MAX);
    let _crit = mm
        .pool_tracker(brew_runtime::MemoryPool::Ledger)
        .reserve_with_priority(64 * KIB, AllocationPriority::CriticalCommit)
        .unwrap();
}

#[test]
fn single_flight_coalesces_concurrent_misses_into_one_backend_load() {
    let mm = MemoryManager::new(
        MemoryManagerConfig {
            limit_bytes: ByteSize::from_bytes(64 * 1024 * 1024),
            ..MemoryManagerConfig::default()
        },
        usize::MAX,
    )
    .unwrap();
    let bm = BufferManager::new(
        BufferManagerConfig {
            capacity_bytes: ByteSize::from_bytes((16 * 1024 * 1024) as u64),
            shards: 64,
            s3fifo_small_ratio: Ratio::new(0.10).unwrap(),
            max_query_pin_bytes: ByteSize::from_bytes((8 * 1024 * 1024) as u64),
        },
        &mm,
    )
    .unwrap();

    let bid = BlockId::new(FileIdentity::new(FileId::new_v7(), 1), 99);
    let workers = 16usize;
    let barrier = Arc::new(Barrier::new(workers));
    let load_calls = Arc::new(AtomicUsize::new(0));

    let mut handles = Vec::with_capacity(workers);
    for _ in 0..workers {
        let bm = bm.clone();
        let barrier = Arc::clone(&barrier);
        let load_calls = Arc::clone(&load_calls);
        handles.push(thread::spawn(move || {
            let qid = QueryId::new_v7();
            barrier.wait();
            let pin = bm
                .pin_or_load(qid, bid, || {
                    load_calls.fetch_add(1, Ordering::SeqCst);
                    thread::sleep(Duration::from_millis(30));
                    Ok(vec![0x5Au8; 8192])
                })
                .unwrap();
            assert_eq!(pin.len(), 8192);
            assert_eq!(pin.as_bytes()[0], 0x5A);
            assert_eq!(pin.as_bytes()[8191], 0x5A);
        }));
    }

    for h in handles {
        h.join().unwrap();
    }

    assert_eq!(
        load_calls.load(Ordering::SeqCst),
        1,
        "16 concurrent misses on the same BlockId must coalesce into exactly 1 backend load"
    );
    let snap = bm.metrics_snapshot();
    assert_eq!(snap.misses_total, 1);
    assert!(
        snap.single_flight_coalesced_total >= 1,
        "single-flight coalesced counter must record coalesced waiters"
    );
}

#[test]
fn buffer_manager_loads_through_io_manager_and_enforces_shared_cache_policy() {
    let dir = std::env::temp_dir().join(format!("brew_rt_bm_io_{}", FileId::new_v7()));
    std::fs::create_dir_all(&dir).unwrap();
    let file_path = dir.join("blocks.bin");
    let path_str = file_path.to_str().unwrap();

    let mm = MemoryManager::new(
        MemoryManagerConfig {
            limit_bytes: ByteSize::from_bytes(64 * 1024 * 1024),
            ..MemoryManagerConfig::default()
        },
        usize::MAX,
    )
    .unwrap();
    let io = IoManager::new(IoManagerConfig::default(), &mm).unwrap();
    let fs = LocalFileSystem::default();
    let bm = BufferManager::new(
        BufferManagerConfig {
            capacity_bytes: ByteSize::from_bytes((16 * 1024 * 1024) as u64),
            shards: 64,
            s3fifo_small_ratio: Ratio::new(0.10).unwrap(),
            max_query_pin_bytes: ByteSize::from_bytes((8 * 1024 * 1024) as u64),
        },
        &mm,
    )
    .unwrap();

    let identity = FileIdentity::new(FileId::new_v7(), 1);
    let data: Vec<u8> = (0..12_345usize).map(|i| (i % 251) as u8).collect();

    // Write file via BypassCache PrivateDurableWrite handle.
    let write_handle = fs
        .open(
            path_str,
            brew_runtime::OpenPurpose::PrivateDurableWrite.options(identity),
        )
        .unwrap();
    io.write_at(&write_handle, 0, &data, IoPriority::Normal)
        .unwrap();
    io.fdatasync(&write_handle, IoPriority::CommitReserved)
        .unwrap();

    let qid = QueryId::new_v7();
    let bid = BlockId::new(identity, 0);

    // Passing a BypassCache handle to BufferManager::pin_or_load_io must be rejected.
    let err = bm
        .pin_or_load_io(qid, bid, &io, &write_handle, 0, 4096)
        .expect_err("BypassCache handle must be rejected by BufferManager::pin_or_load_io");
    assert_eq!(err.kind(), ErrorKind::InvalidInput);
    drop(write_handle);

    // Reopen as SharedCache ReadOnlyBlock and verify miss -> IoManager read -> cache hit.
    let read_handle = fs
        .open(
            path_str,
            brew_runtime::OpenPurpose::ReadOnlyBlock.options(identity),
        )
        .unwrap();
    let reads_before = io.metrics_snapshot().logical_read_requests_total;
    let pin1 = bm
        .pin_or_load_io(qid, bid, &io, &read_handle, 17, 5000)
        .unwrap();
    assert_eq!(pin1.as_bytes(), &data[17..5017]);
    assert_eq!(
        io.metrics_snapshot().logical_read_requests_total,
        reads_before + 1
    );

    // Second access hits BufferManager directly with zero additional backend I/O!
    let pin2 = bm
        .pin_or_load_io(qid, bid, &io, &read_handle, 17, 5000)
        .unwrap();
    assert_eq!(pin2.as_bytes(), &data[17..5017]);
    assert_eq!(
        io.metrics_snapshot().logical_read_requests_total,
        reads_before + 1
    );
    assert_eq!(bm.metrics_snapshot().hits_total, 1);

    drop(pin1);
    drop(pin2);
    drop(read_handle);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn cache_shares_immutable_files_and_isolates_copies_and_replacements() {
    let mm = MemoryManager::new(MemoryManagerConfig::default(), usize::MAX).unwrap();
    let io = IoManager::new(IoManagerConfig::default(), &mm).unwrap();
    let fs = LocalFileSystem::local(false, 4096).unwrap();
    let bm = BufferManager::new(BufferManagerConfig::default(), &mm).unwrap();
    let dir = std::env::temp_dir().join(format!("brew-cache-{}", FileId::new_v7()));
    std::fs::create_dir(&dir).unwrap();
    let path = dir.join("data");
    let nil = FileIdentity::new(FileId::nil(), 1);
    let opts = brew_runtime::OpenPurpose::PrivateDurableWrite.options(nil);
    assert_eq!(
        fs.open(path.to_str().unwrap(), opts).unwrap_err().kind(),
        ErrorKind::InvalidInput
    );
    assert!(!path.exists());
    assert_eq!(
        bm.pin_or_load(QueryId::new_v7(), BlockId::new(nil, 0), || panic!(
            "invalid key reached loader"
        ))
        .unwrap_err()
        .kind(),
        ErrorKind::InvalidInput
    );
    std::fs::write(&path, b"original").unwrap();
    let open = |path: &std::path::Path, identity| {
        fs.open(
            path.to_str().unwrap(),
            brew_runtime::OpenPurpose::ReadOnlyBlock.options(identity),
        )
        .unwrap()
    };
    let load = |file, handle: &Arc<brew_filesystem::FileHandle>| {
        bm.pin_or_load_io(QueryId::new_v7(), BlockId::new(file, 0), &io, handle, 0, 8)
    };
    let id = FileIdentity::new(FileId::new_v7(), 1);
    let first = load(id, &open(&path, id)).unwrap();
    let shared = load(id, &open(&path, id)).unwrap();
    assert_eq!(first.as_bytes().as_ptr(), shared.as_bytes().as_ptr());

    // Independent copies can restart version numbering with a fresh physical ID.
    for (name, bytes) in [("clone", b"modified"), ("restore", b"restored")] {
        let copy = dir.join(name);
        std::fs::copy(&path, &copy).unwrap();
        std::fs::write(&copy, bytes).unwrap();
        let fresh = FileIdentity::new(FileId::new_v7(), 1);
        let handle = open(&copy, fresh);
        assert_eq!(load(fresh, &handle).unwrap().as_bytes(), bytes);
        assert_eq!(
            load(id, &handle).unwrap_err().kind(),
            ErrorKind::InvalidInput
        );
    }

    let staged = dir.join("staged");
    std::fs::write(&staged, b"replaced").unwrap();
    std::fs::rename(&staged, &path).unwrap();
    let next = FileIdentity::new(id.file_id, 2);
    let handle = open(&path, next);
    assert_eq!(
        load(id, &handle).unwrap_err().kind(),
        ErrorKind::InvalidInput
    );
    assert_eq!(load(next, &handle).unwrap().as_bytes(), b"replaced");
    assert_eq!(first.as_bytes(), b"original");
    drop(handle);
    std::fs::remove_dir_all(dir).unwrap();
}
