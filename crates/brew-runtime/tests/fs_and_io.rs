//! Acceptance tests for `LocalFileSystem`, `FileHandle`, `IoManager`, `PosixPoolBackend`,
//! Linux `IoUringBackend`, `O_DIRECT` alignment/tail truncation, `tmpfs` fallback,
//! and dual-resource atomic admission with 15% reserved commit slots.
//!
//! Covers `docs/zh/design/runtime.md` §6 and §8 (#7).

use std::path::{Path, PathBuf};
use std::sync::{Arc, Condvar, Mutex};

use brew_common::{ByteSize, DatabaseId, ErrorKind, Ratio};
use brew_filesystem::{FileId, FileIdentity, FsCapabilities, LocalFileSystem, resolve_local_path};
use brew_runtime::{
    CachePolicy, IoManager, IoManagerConfig, IoPriority, MemoryManager, MemoryManagerConfig,
    OpenPurpose, PosixPoolBackend,
};

struct TempDirGuard(PathBuf);

impl TempDirGuard {
    fn in_base(base: &Path, prefix: &str) -> Self {
        let dir = base.join(format!("{prefix}_{}", FileId::new_v7()));
        std::fs::create_dir_all(&dir).expect("failed to create test temp dir");
        Self(dir)
    }

    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for TempDirGuard {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn deterministic_bytes(len: usize, seed: u8) -> Vec<u8> {
    (0..len)
        .map(|i| ((i.wrapping_mul(31).wrapping_add(seed as usize)) % 251) as u8)
        .collect()
}

fn run_unaligned_and_tail_roundtrip(
    label: &str,
    fs: &LocalFileSystem,
    io: &IoManager,
    dir: &Path,
    expect_direct_active: bool,
) {
    let file_path = dir.join(format!("{label}_data.bin"));
    let path_str = file_path.to_str().unwrap();
    let id = FileIdentity::new(DatabaseId::new_v7(), FileId::new_v7(), 1);

    // 1. Sequential write ending in a non-4 KiB tail (`8192 + 37 = 8229` bytes, `runtime.md` §8 #7).
    let expected = deterministic_bytes(8192 + 37, 7);
    {
        let wh = fs
            .open(path_str, OpenPurpose::PrivateDurableWrite.options(id))
            .unwrap();
        if expect_direct_active {
            assert!(
                wh.is_direct_io_active(),
                "[{label}] expected O_DIRECT active on `{path_str}`"
            );
        }
        // Write first 8192 bytes aligned, then 37-byte tail.
        io.write_at(&wh, 0, &expected[..8192], IoPriority::Normal)
            .unwrap();
        io.write_at(&wh, 8192, &expected[8192..], IoPriority::Normal)
            .unwrap();
        io.fdatasync(&wh, IoPriority::CommitReserved).unwrap();
        assert_eq!(
            wh.logical_len().unwrap(),
            8229,
            "[{label}] file length must be truncated to exact 8229 bytes"
        );
    }

    // Verify exact bytes on disk via standard library read.
    let std_bytes = std::fs::read(&file_path).unwrap();
    assert_eq!(std_bytes.len(), 8229);
    assert_eq!(std_bytes, expected);

    // 2. Arbitrary unaligned mid-file write (preserves surrounding bytes and exact length).
    let mut expected_mut = expected;
    let patch = deterministic_bytes(500, 99);
    {
        let mut opts = OpenPurpose::Metadata.options(id);
        opts.truncate = false;
        let wh = fs.open(path_str, opts).unwrap();
        io.write_at(&wh, 4090, &patch, IoPriority::Normal).unwrap();
        io.fdatasync(&wh, IoPriority::CommitReserved).unwrap();
        assert_eq!(wh.logical_len().unwrap(), 8229);
    }
    expected_mut[4090..4590].copy_from_slice(&patch);
    assert_eq!(std::fs::read(&file_path).unwrap(), expected_mut);

    // 3. Arbitrary unaligned reads matching `runtime.md` §8 #7 (`offset=13, len=5000`; `offset=4095, len=2`; tail & EOF crossing).
    let rh = fs
        .open(path_str, OpenPurpose::ReadOnlyBlock.options(id))
        .unwrap();
    if expect_direct_active {
        assert!(rh.is_direct_io_active());
    }

    let before_snap = io.metrics_snapshot();
    let cases: &[(u64, usize)] = &[
        (0, 1),
        (13, 5000),
        (4095, 2),
        (4096, 4096),
        (8190, 39),
        (8200, 200), // crosses EOF: must clamp cleanly to 29 bytes
        (9000, 100), // past EOF: must return 0 bytes
        (0, 8229),
    ];

    for &(off, len) in cases {
        let slice = io.read_range(&rh, off, len, IoPriority::Normal).unwrap();
        let start = (off as usize).min(expected_mut.len());
        let end = start.saturating_add(len).min(expected_mut.len());
        assert_eq!(
            slice.as_bytes(),
            &expected_mut[start..end],
            "[{label}] unaligned read mismatch at offset={off}, len={len}"
        );
        assert!(
            slice.backend_bytes() >= slice.len(),
            "[{label}] backend_bytes ({}) must be >= logical len ({})",
            slice.backend_bytes(),
            slice.len()
        );
    }

    let after_snap = io.metrics_snapshot();
    let logical_delta = after_snap.logical_read_bytes_total - before_snap.logical_read_bytes_total;
    let backend_delta = after_snap.backend_read_bytes_total - before_snap.backend_read_bytes_total;
    assert!(
        backend_delta >= logical_delta,
        "[{label}] backend_read_bytes ({backend_delta}) must be >= logical_read_bytes ({logical_delta})"
    );
    if expect_direct_active {
        assert!(
            backend_delta > logical_delta,
            "[{label}] unaligned O_DIRECT reads must report strict read amplification (backend={backend_delta} > logical={logical_delta})"
        );
    }
}

#[test]
fn filesystem_capabilities_uri_routing_and_inode_identity_isolation() {
    // OpenPurpose -> CachePolicy mapping (zero reverse naming).
    assert_eq!(
        OpenPurpose::ReadOnlyBlock.cache_policy(),
        CachePolicy::SharedCache
    );
    assert_eq!(
        OpenPurpose::PrivateDurableWrite.cache_policy(),
        CachePolicy::BypassCache
    );
    assert_eq!(
        OpenPurpose::TempSpill.cache_policy(),
        CachePolicy::BypassCache
    );
    assert_eq!(
        OpenPurpose::Metadata.cache_policy(),
        CachePolicy::BypassCache
    );
    assert_eq!(
        OpenPurpose::ExternalScan.cache_policy(),
        CachePolicy::BypassCache
    );

    // URI resolution checks.
    assert_eq!(
        resolve_local_path("file:///tmp/test.bin").unwrap(),
        PathBuf::from("/tmp/test.bin")
    );
    assert_eq!(
        resolve_local_path("file://localhost/tmp/test.bin").unwrap(),
        PathBuf::from("/tmp/test.bin")
    );
    assert_eq!(
        resolve_local_path("s3://bucket/key").unwrap_err().kind(),
        ErrorKind::Unsupported
    );
    assert_eq!(
        resolve_local_path("").unwrap_err().kind(),
        ErrorKind::InvalidInput
    );

    let dir = TempDirGuard::in_base(&std::env::temp_dir(), "brew_rt_fs_cap");
    let missing_file = dir.path().join("must_not_be_created.bin");
    let missing_str = missing_file.to_str().unwrap();

    // Read-only LocalFileSystem rejects PrivateDurableWrite upfront with ZERO file creation side effects.
    let ro_fs = LocalFileSystem::new(FsCapabilities::READ, false, 4096).unwrap();
    let id = FileIdentity::new(DatabaseId::new_v7(), FileId::new_v7(), 1);
    let err = ro_fs
        .open(missing_str, OpenPurpose::PrivateDurableWrite.options(id))
        .expect_err("read-only FS must reject PrivateDurableWrite upfront");
    assert_eq!(err.kind(), ErrorKind::Unsupported);
    assert!(
        !missing_file.exists(),
        "failed capability check must produce ZERO filesystem side effects"
    );
    assert_eq!(ro_fs.metrics_snapshot().capability_rejections_total, 1);

    // Physical inode binding isolates open handle from same-path atomic replacement.
    let fs = LocalFileSystem::local(false, 4096).unwrap();
    let target = dir.path().join("replaced.bin");
    let staged = dir.path().join("replaced.tmp");
    std::fs::write(&target, b"version-1-payload").unwrap();

    let id_v1 = FileIdentity::new(DatabaseId::new_v7(), FileId::new_v7(), 1);
    let uri = format!("file://{}", target.to_str().unwrap());
    let h_v1 = fs
        .open(&uri, OpenPurpose::ReadOnlyBlock.options(id_v1))
        .unwrap();

    // Atomically replace path with v2 content while h_v1 remains open.
    std::fs::write(&staged, b"version-2-brand-new-payload").unwrap();
    let backend: &dyn brew_filesystem::FileSystem = &fs;
    futures_executor::block_on(backend.rename(staged.to_str().unwrap(), &uri)).unwrap();

    let id_v2 = FileIdentity::new(id_v1.db_id, FileId::new_v7(), 2);
    let h_v2 = fs
        .open(&uri, OpenPurpose::ReadOnlyBlock.options(id_v2))
        .unwrap();

    let mm = MemoryManager::new(MemoryManagerConfig::default(), usize::MAX).unwrap();
    let io = IoManager::with_backend(
        IoManagerConfig::default(),
        &mm,
        Arc::new(PosixPoolBackend::new(2).unwrap()),
    )
    .unwrap();

    let s1 = io.read_range(&h_v1, 0, 64, IoPriority::Normal).unwrap();
    let s2 = io.read_range(&h_v2, 0, 64, IoPriority::Normal).unwrap();
    assert_eq!(s1.as_bytes(), b"version-1-payload");
    assert_eq!(s2.as_bytes(), b"version-2-brand-new-payload");
    assert_eq!(h_v1.identity().file_version, 1);
    assert_eq!(h_v2.identity().file_version, 2);
}

#[test]
fn o_direct_unaligned_and_tail_exactness_on_posix_and_linux_io_uring() {
    // Use workspace-adjacent temp directory (local ext4 supporting O_DIRECT).
    let base_dir = std::env::temp_dir();
    let dir = TempDirGuard::in_base(&base_dir, "brew_rt_direct");

    let mm = MemoryManager::new(
        MemoryManagerConfig {
            limit_bytes: ByteSize::from_bytes(128 * 1024 * 1024),
            ..MemoryManagerConfig::default()
        },
        usize::MAX,
    )
    .unwrap();

    let fs = LocalFileSystem::local(cfg!(target_os = "linux"), 4096).unwrap();

    // Probe whether `base_dir` supports O_DIRECT on this host (ext4/xfs = true, tmpfs = false).
    let probe_path = dir.path().join("probe.bin");
    let probe_h = fs
        .open(
            probe_path.to_str().unwrap(),
            OpenPurpose::PrivateDurableWrite.options(FileIdentity::new(
                DatabaseId::new_v7(),
                FileId::new_v7(),
                1,
            )),
        )
        .unwrap();
    let host_supports_direct = probe_h.is_direct_io_active();
    drop(probe_h);
    eprintln!(
        "[O_DIRECT probe] dir={} direct_io_active={}",
        dir.path().display(),
        host_supports_direct
    );

    // 1. Explicit PosixPoolBackend validation.
    let posix_io = IoManager::with_backend(
        IoManagerConfig {
            uring_enabled: false,
            ..IoManagerConfig::default()
        },
        &mm,
        Arc::new(PosixPoolBackend::new(4).unwrap()),
    )
    .unwrap();
    assert_eq!(posix_io.backend_name(), "posix_pool");
    assert!(!posix_io.is_io_uring_active());
    run_unaligned_and_tail_roundtrip(
        "posix_pool",
        &fs,
        &posix_io,
        dir.path(),
        host_supports_direct,
    );

    // 2. Linux IoUringBackend validation (or explicit seccomp fallback verification).
    #[cfg(target_os = "linux")]
    {
        let uring_io = IoManager::new(
            IoManagerConfig {
                uring_enabled: true,
                direct_enabled: true,
                ..IoManagerConfig::default()
            },
            &mm,
        )
        .unwrap();

        if uring_io.is_io_uring_active() {
            eprintln!("[Linux io_uring] REAL IoUringBackend ACTIVE (io_uring_setup succeeded)");
            assert_eq!(uring_io.backend_name(), "io_uring");
            assert!(uring_io.io_uring_fallback_reason().is_none());
            run_unaligned_and_tail_roundtrip(
                "io_uring",
                &fs,
                &uring_io,
                dir.path(),
                host_supports_direct,
            );

            // Also verify async callback read path on real io_uring.
            let async_file = dir.path().join("io_uring_data.bin");
            let expected = std::fs::read(&async_file).unwrap();
            let rh = fs
                .open(
                    async_file.to_str().unwrap(),
                    OpenPurpose::ReadOnlyBlock.options(FileIdentity::new(
                        DatabaseId::new_v7(),
                        FileId::new_v7(),
                        2,
                    )),
                )
                .unwrap();

            let done = Arc::new((Mutex::new(None), Condvar::new()));
            let done_cb = Arc::clone(&done);
            let _token = uring_io
                .submit_read_async(&rh, 13, 5000, IoPriority::Normal, move |res| {
                    let (lock, cvar) = &*done_cb;
                    let mut guard = lock.lock().unwrap();
                    *guard = Some(res.map(|s| s.to_vec()));
                    cvar.notify_one();
                })
                .unwrap();

            let (lock, cvar) = &*done;
            let mut guard = lock.lock().unwrap();
            while guard.is_none() {
                guard = cvar.wait(guard).unwrap();
            }
            let got = guard.take().unwrap().unwrap();
            assert_eq!(got, expected[13..5013]);
        } else {
            eprintln!(
                "[Linux io_uring] fallback to PosixPoolBackend: {:?}",
                uring_io.io_uring_fallback_reason()
            );
            assert_eq!(uring_io.backend_name(), "posix_pool");
            assert!(uring_io.io_uring_fallback_reason().is_some());
        }
    }
}

#[test]
fn tmpfs_and_simulated_direct_io_fallback_degrade_safely_to_buffered_io() {
    let mm = MemoryManager::new(
        MemoryManagerConfig {
            limit_bytes: ByteSize::from_bytes(64 * 1024 * 1024),
            ..MemoryManagerConfig::default()
        },
        usize::MAX,
    )
    .unwrap();
    let io = IoManager::new(IoManagerConfig::default(), &mm).unwrap();

    // 1. Real Linux `tmpfs` (`/dev/shm`) O_DIRECT fallback verification (`runtime.md` §8 #7).
    let dev_shm = Path::new("/dev/shm");
    if cfg!(target_os = "linux") && dev_shm.is_dir() {
        let dir = TempDirGuard::in_base(dev_shm, "brew_rt_tmpfs");
        let fs = LocalFileSystem::local(true, 4096).unwrap();
        let file_path = dir.path().join("spill_tmpfs.bin");
        let id = FileIdentity::new(DatabaseId::new_v7(), FileId::new_v7(), 1);

        let handle = fs
            .open(
                file_path.to_str().unwrap(),
                OpenPurpose::TempSpill.options(id).with_direct_io(true),
            )
            .unwrap();
        assert!(
            !handle.is_direct_io_active(),
            "tmpfs (/dev/shm) must degrade O_DIRECT to Buffered I/O"
        );
        assert!(handle.did_fallback_to_buffered());

        let payload = deterministic_bytes(8192 + 37, 42);
        io.write_at(&handle, 0, &payload, IoPriority::Normal)
            .unwrap();
        let slice = io
            .read_range(&handle, 13, 5000, IoPriority::Normal)
            .unwrap();
        assert_eq!(slice.as_bytes(), &payload[13..5013]);

        let fs_snap = fs.metrics_snapshot();
        assert!(fs_snap.direct_io_fallbacks_total >= 1);
        assert!(!fs_snap.recent_fallback_events.is_empty());
        assert!(
            fs_snap.fadvise_dontneed_total >= 1,
            "buffered fallback on TempSpill must invoke posix_fadvise(POSIX_FADV_DONTNEED)"
        );
        eprintln!(
            "[tmpfs fallback] path={} fallback_reason=\"{}\" fadvise_calls={}",
            file_path.display(),
            fs_snap.recent_fallback_events[0].reason,
            fs_snap.fadvise_dontneed_total
        );
    }

    // 2. Deterministic simulated fallback via `FileHandle::degrade_to_buffered` & no-DIRECT_IO caps.
    let dir = TempDirGuard::in_base(&std::env::temp_dir(), "brew_rt_sim_fallback");
    let no_dio_fs = LocalFileSystem::new(
        FsCapabilities::LOCAL_DEFAULT.without(FsCapabilities::DIRECT_IO),
        true,
        4096,
    )
    .unwrap();
    let f1 = dir.path().join("no_dio.bin");
    let h1 = no_dio_fs
        .open(
            f1.to_str().unwrap(),
            OpenPurpose::PrivateDurableWrite.options(FileIdentity::new(
                DatabaseId::new_v7(),
                FileId::new_v7(),
                1,
            )),
        )
        .unwrap();
    assert!(!h1.is_direct_io_active());
    assert!(h1.did_fallback_to_buffered());
    assert_eq!(no_dio_fs.metrics_snapshot().direct_io_fallbacks_total, 1);

    let data = deterministic_bytes(5005, 19);
    io.write_at(&h1, 0, &data, IoPriority::Normal).unwrap();
    let read_back = io.read_range(&h1, 0, 5005, IoPriority::Normal).unwrap();
    assert_eq!(read_back.as_bytes(), data.as_slice());

    // 3. Live `O_DIRECT` -> Buffered I/O transition on an already-open handle preserves inode & data.
    let live_fs = LocalFileSystem::local(cfg!(target_os = "linux"), 4096).unwrap();
    let f2 = dir.path().join("live_degrade.bin");
    let h2 = live_fs
        .open(
            f2.to_str().unwrap(),
            OpenPurpose::PrivateDurableWrite.options(FileIdentity::new(
                DatabaseId::new_v7(),
                FileId::new_v7(),
                1,
            )),
        )
        .unwrap();
    io.write_at(&h2, 0, &data, IoPriority::Normal).unwrap();
    if h2.is_direct_io_active() {
        assert!(
            h2.degrade_to_buffered("simulated EINVAL degradation")
                .unwrap()
        );
        assert!(!h2.is_direct_io_active());
        assert!(h2.did_fallback_to_buffered());
        assert!(!h2.degrade_to_buffered("idempotent second call").unwrap());
    }
    let after_degrade = io.read_range(&h2, 0, 5005, IoPriority::Normal).unwrap();
    assert_eq!(after_degrade.as_bytes(), data.as_slice());
}

#[test]
fn dual_resource_admission_reserved_15pct_commit_slots_and_readahead_shrink() {
    // Configure tight IoBuffer pool (64 KiB) and 10 concurrency slots with 20% reserved (8 general + 2 reserved commit).
    const KIB: usize = 1024;
    let mm = MemoryManager::new(
        MemoryManagerConfig {
            limit_bytes: ByteSize::from_bytes((512 * KIB) as u64),
            thread_slab_bytes: ByteSize::from_bytes((16 * KIB) as u64),
            default_query_limit_bytes: ByteSize::from_bytes((256 * KIB) as u64),
            reclaim_timeout_ms: 100,
            ..Default::default()
        },
        usize::MAX,
    )
    .unwrap();

    let io_cfg = IoManagerConfig {
        max_concurrency: 10,
        reserved_commit_ratio: Ratio::new(0.20).unwrap(), // 2 reserved commit slots, 8 general slots
        buffer_pool_bytes: ByteSize::from_bytes((64 * KIB) as u64),
        readahead_window_bytes: ByteSize::from_bytes((256 * KIB) as u64),
        admission_timeout_ms: 100,
        ..IoManagerConfig::default()
    };
    assert_eq!(io_cfg.general_slots(), 8);
    assert_eq!(io_cfg.reserved_commit_slots(), 2);

    let io = IoManager::new(io_cfg, &mm).unwrap();

    // 1. Saturate 100% of general (normal) I/O slots.
    let mut normal_permits = Vec::new();
    for _ in 0..8 {
        normal_permits.push(
            io.try_acquire_permit(IoPriority::Normal)
                .expect("general slot must be available"),
        );
    }
    // 9th normal request MUST be rejected (cannot encroach on reserved commit slots).
    assert!(
        io.try_acquire_permit(IoPriority::Normal).is_none(),
        "Normal priority must never consume reserved commit slots"
    );

    // High-priority CommitReserved requests MUST be admitted immediately using the reserved pool!
    let commit_p1 = io
        .try_acquire_permit(IoPriority::CommitReserved)
        .expect("CommitReserved must immediately succeed when general slots are 100% full");
    assert!(commit_p1.is_reserved_commit_slot());

    // Even perform a real fdatasync while all 8 normal slots are saturated!
    let dir = TempDirGuard::in_base(&std::env::temp_dir(), "brew_rt_reserved_slots");
    let fs = LocalFileSystem::local(false, 4096).unwrap();
    let fpath = dir.path().join("commit_sync.bin");
    let fh = fs
        .open(
            fpath.to_str().unwrap(),
            OpenPurpose::PrivateDurableWrite.options(FileIdentity::new(
                DatabaseId::new_v7(),
                FileId::new_v7(),
                1,
            )),
        )
        .unwrap();
    io.fdatasync(&fh, IoPriority::CommitReserved)
        .expect("CommitReserved fdatasync must complete immediately via reserved slot");

    let snap = io.metrics_snapshot();
    assert_eq!(snap.inflight_general_ops, 8);
    assert_eq!(snap.inflight_reserved_commit_ops, 1);
    assert_eq!(snap.sync_requests_total, 1);

    drop(commit_p1);
    drop(normal_permits);
    assert_eq!(io.metrics_snapshot().inflight_total_ops, 0);

    // 2. Dual-resource atomicity: exhaust IoBuffer budget (64 KiB) with one admission;
    //    a second admission asking for 16 KiB fails and MUST NOT leak an IoPermit!
    let (_p_hold, buf_hold) = io
        .try_acquire_admission(64 * KIB, 4096, IoPriority::Normal)
        .unwrap();
    assert_eq!(buf_hold.addr() % 4096, 0);
    assert_eq!(buf_hold.capacity(), 64 * KIB);

    let err = io
        .try_acquire_admission(16 * KIB, 4096, IoPriority::Normal)
        .expect_err("exhausted IoBuffer pool must reject dual-resource admission");
    assert_eq!(err.kind(), ErrorKind::ResourceExhausted);
    assert_eq!(
        io.metrics_snapshot().inflight_total_ops,
        1,
        "failed dual-resource admission must immediately release IoPermit (zero leak)"
    );
    drop(_p_hold);
    drop(buf_hold);
    let _ = io.drain_buffer_pool();
    assert_eq!(io.metrics_snapshot().inflight_total_ops, 0);

    // 3. MemoryManager Soft watermark (>= 75%) triggers IoManager's SoftReclaimStage::ShrinkReadahead!
    let initial_ra = io.readahead_window_bytes();
    assert_eq!(initial_ra, 256 * KIB);
    let q_budget = mm
        .create_query_tracker(brew_common::QueryId::new_v7(), Some(450 * KIB))
        .unwrap();
    // 400 KiB > 75% of 512 KiB (384 KiB) -> enters Soft pressure and fires SoftReclaimHook!
    let _pressure_res = q_budget.reserve(400 * KIB).unwrap();
    assert!(
        io.readahead_window_bytes() < initial_ra,
        "MemoryManager Soft watermark must shrink IoManager readahead window"
    );
    assert!(io.metrics_snapshot().readahead_shrink_total >= 1);
}

#[test]
fn aligned_pool_moves_one_allocation_through_cache_transfer_and_reclaim() {
    use brew_runtime::{AlignedBufferPool, AllocationPriority::Normal, MemoryPool};
    let mm = MemoryManager::new(
        MemoryManagerConfig {
            thread_slab_bytes: ByteSize::from_bytes(1),
            ..Default::default()
        },
        usize::MAX,
    )
    .unwrap();
    let pool = AlignedBufferPool::new(4096, 65536, &mm).unwrap();
    let target = mm.pool_tracker(MemoryPool::BufferManager);
    let io = mm.pool_tracker(MemoryPool::IoBuffer);
    target.set_limit_bytes(1).unwrap();
    assert!(pool.try_acquire(usize::MAX, 4096, Normal).is_err());
    assert!(pool.try_acquire(1, 3, Normal).is_err());
    let mut buf = pool.try_acquire(2, 4096, Normal).unwrap();
    let addr = buf.addr();
    let before = mm.root_tracker().allocation_stats();
    assert_eq!(before.live_bytes, 4096);
    assert!(buf.detach_and_transfer_to(&target).is_err());
    drop(buf);
    assert_eq!(pool.cached_bytes(), 4096);
    assert_eq!(io.allocation_stats(), before);
    let mut reused = pool.try_acquire(1, 4096, Normal).unwrap();
    assert_eq!(reused.addr(), addr);
    assert_eq!(mm.root_tracker().reserved_bytes(), 4096);
    assert_eq!(mm.root_tracker().allocation_stats(), before);
    target.set_limit_bytes(4096).unwrap();
    reused.detach_and_transfer_to(&target).unwrap();
    assert_eq!(mm.root_tracker().allocation_stats(), before);
    assert_eq!(io.allocation_stats().live_bytes, 0);
    assert_eq!(target.allocation_stats().live_bytes, 4096);
    drop(reused);
    assert_eq!(pool.cached_bytes(), 0);
    assert_eq!(mm.root_tracker().reserved_bytes(), 0);
    drop(pool.try_acquire(1, 4096, Normal).unwrap());
    assert_eq!(pool.drain_cached(), 4096);
    assert_eq!(mm.root_tracker().reserved_bytes(), 0);
    assert_eq!(mm.root_tracker().allocation_stats().freed_bytes, 8192);
}

#[cfg(feature = "remote-io")]
#[test]
fn object_range_uses_runtime_admission_and_releases_after_errors() {
    use brew_filesystem::{FileSystem, MemoryFileSystem};
    let mm = MemoryManager::new(
        MemoryManagerConfig {
            limit_bytes: ByteSize::from_bytes(128 * 1024 * 1024),
            ..Default::default()
        },
        usize::MAX,
    )
    .unwrap();
    let io = IoManager::new(IoManagerConfig::default(), &mm).unwrap();
    let store = futures_executor::block_on(async {
        let store = MemoryFileSystem::new().await.unwrap();
        store.put_immutable("block", b"12345678").await.unwrap();
        Arc::new(store)
    });
    let baseline = io.metrics_snapshot();
    assert!(
        io.try_submit_range(
            store.clone(),
            "block".into(),
            1..6,
            IoPriority::Normal,
            |_| panic!()
        )
        .is_err()
    );
    io.enable_remote_io(1).unwrap();
    let read = |range| {
        let (tx, rx) = std::sync::mpsc::channel();
        io.try_submit_range(
            store.clone(),
            "block".into(),
            range,
            IoPriority::Normal,
            move |r| tx.send(r).unwrap(),
        )
        .unwrap();
        rx.recv_timeout(std::time::Duration::from_secs(5)).unwrap()
    };
    assert!(read(5..10).is_err());
    let bytes = read(1..6).unwrap();
    assert_eq!(io.metrics_snapshot().inflight_total_ops, 0);
    assert_eq!(bytes.as_bytes(), b"23456");
    assert_eq!(
        io.metrics_snapshot().logical_read_bytes_total,
        baseline.logical_read_bytes_total + 5
    );
}

#[cfg(feature = "remote-io")]
#[test]
fn remote_cancellation_and_shutdown_release_slots_before_callback() {
    use brew_filesystem::FileSystem;
    use std::{sync::mpsc, time::Duration};
    struct Pending(mpsc::Sender<()>);
    #[async_trait::async_trait]
    impl FileSystem for Pending {
        fn capabilities(&self) -> FsCapabilities {
            FsCapabilities::RANGE_READ
        }
        async fn read_range_into(
            &self,
            _: &str,
            _: std::ops::Range<u64>,
            _: &mut [u8],
        ) -> std::io::Result<()> {
            self.0.send(()).unwrap();
            std::future::pending().await
        }
    }
    let mm = MemoryManager::new(MemoryManagerConfig::default(), usize::MAX).unwrap();
    let timeout = Duration::from_secs(5);
    for shutdown in [false, true] {
        let io = IoManager::new(IoManagerConfig::default(), &mm).unwrap();
        io.enable_remote_io(1).unwrap();
        let (tx, rx) = mpsc::channel();
        let (done, result) = mpsc::channel();
        let token = io
            .try_submit_range(
                Arc::new(Pending(tx)),
                "key".into(),
                0..4096,
                IoPriority::Normal,
                move |r| done.send(r.map(|_| ())).unwrap(),
            )
            .unwrap();
        rx.recv_timeout(timeout).unwrap();
        assert_eq!(io.metrics_snapshot().inflight_total_ops, 1);
        // The sole network worker must still progress while the read is pending.
        let (tx, rx) = mpsc::channel();
        io.try_submit_remote(IoPriority::CommitReserved, async { Ok(42) }, move |v| {
            tx.send(v).unwrap()
        })
        .unwrap();
        assert_eq!(rx.recv_timeout(timeout).unwrap().unwrap(), 42);
        if shutdown {
            drop(io)
        } else {
            io.cancel(token).unwrap();
        }
        assert_eq!(
            result.recv_timeout(timeout).unwrap().unwrap_err().kind(),
            ErrorKind::Cancelled
        );
        assert!(matches!(
            result.recv_timeout(timeout),
            Err(mpsc::RecvTimeoutError::Disconnected)
        ));
    }
}

#[cfg(feature = "s3")]
#[test]
fn minio_range_and_conditional_write_on_io_manager() {
    use brew_filesystem::{FileSystem, S3FileSystem};
    use std::{sync::mpsc, time::Duration};
    let mm = MemoryManager::new(MemoryManagerConfig::default(), usize::MAX).unwrap();
    let io = IoManager::new(IoManagerConfig::default(), &mm).unwrap();
    io.enable_remote_io(1).unwrap();
    let timeout = Duration::from_secs(15);
    let (tx, rx) = mpsc::channel();
    io.try_submit_remote(
        IoPriority::CommitReserved,
        async {
            let fs = Arc::new(
                S3FileSystem::from_env(&std::env::var("BREW_TEST_BUCKET").unwrap()).await?,
            );
            let key = FileId::new_v7().to_string();
            let v = fs.put_immutable(&key, b"initial").await?;
            fs.compare_and_swap(&key, &v, &vec![42; 524288]).await?;
            Ok((fs, key))
        },
        move |r| tx.send(r).unwrap(),
    )
    .unwrap();
    let (fs, key) = rx.recv_timeout(timeout).unwrap().unwrap();
    let (tx, rx) = mpsc::channel();
    io.try_submit_range(
        fs.clone(),
        key.clone(),
        123..501234,
        IoPriority::Normal,
        move |r| tx.send(r).unwrap(),
    )
    .unwrap();
    let buf = rx.recv_timeout(timeout).unwrap().unwrap();
    assert_eq!(buf.as_bytes(), vec![42; 501111]);
    let (tx, rx) = mpsc::channel();
    io.try_submit_remote(
        IoPriority::Normal,
        async move {
            fs.delete(&key).await?;
            Ok(())
        },
        move |r| tx.send(r).unwrap(),
    )
    .unwrap();
    rx.recv_timeout(timeout).unwrap().unwrap();
    assert_eq!(io.metrics_snapshot().inflight_total_ops, 0);
}

#[cfg(all(unix, feature = "remote-io"))]
#[test]
fn rooted_local_range_uses_io_worker() {
    use brew_filesystem::FileSystem;
    let dir = TempDirGuard::in_base(&std::env::temp_dir(), "brew_rooted");
    let fs = futures_executor::block_on(async {
        let local = LocalFileSystem::at(dir.path()).await.unwrap();
        local.put_immutable("data", b"abcde").await.unwrap();
        Arc::new(local)
    });
    let mm = MemoryManager::new(MemoryManagerConfig::default(), usize::MAX).unwrap();
    let io = IoManager::new(IoManagerConfig::default(), &mm).unwrap();
    io.enable_remote_io(1).unwrap();
    let (tx, rx) = std::sync::mpsc::channel();
    io.try_submit_range(fs, "data".into(), 1..4, IoPriority::Normal, move |r| {
        tx.send(r).unwrap()
    })
    .unwrap();
    let bytes = rx
        .recv_timeout(std::time::Duration::from_secs(5))
        .unwrap()
        .unwrap();
    assert_eq!(bytes.as_bytes(), b"bcd");
}
