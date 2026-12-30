//! Contract tests for `brew-runtime` relocated contracts:
//! `FileId`, `BlockId`, `MemoryWatermarks`, `OpenPurpose`/`CachePolicy`, and `CachedBlockPin`.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use brew_common::{DatabaseId, ErrorKind};
use brew_runtime::{BlockId, CachePolicy, CachedBlockPin, FileId, MemoryWatermarks, OpenPurpose};

#[test]
fn file_id_and_block_id_identity() {
    let db = DatabaseId::new_v7();
    let f1 = FileId::new_v7();
    let f2 = FileId::new_v7();
    assert_eq!(f1.version(), 7);
    assert!(f1 < f2);

    let b1 = BlockId::new(db, f1, 1, 0);
    let b2 = BlockId::new(db, f1, 2, 0);
    let b3 = BlockId::new(db, f1, 1, 1);
    assert_ne!(b1, b2);
    assert_ne!(b1, b3);
    assert!(b1.to_string().contains(":v1#0"));
}

#[test]
fn memory_watermarks_validation_and_headroom() {
    let wm = MemoryWatermarks::default();
    assert_eq!(wm.soft().get(), 0.75);
    assert_eq!(wm.spill().get(), 0.85);
    assert_eq!(wm.hard().get(), 0.92);
    assert!((wm.reserved_headroom_ratio().get() - 0.08).abs() < 1e-12);

    assert_eq!(
        MemoryWatermarks::new(0.49, 0.80, 0.90).unwrap_err().kind(),
        ErrorKind::InvalidInput
    );
    assert_eq!(
        MemoryWatermarks::new(0.75, 0.85, 0.96).unwrap_err().kind(),
        ErrorKind::InvalidInput
    );
    assert_eq!(
        MemoryWatermarks::new(0.85, 0.85, 0.92).unwrap_err().kind(),
        ErrorKind::InvalidInput
    );
}

#[test]
fn open_purpose_cache_policy_and_cached_block_pin() {
    assert_eq!(
        OpenPurpose::ReadOnlyBlock.cache_policy(),
        CachePolicy::SharedCache
    );
    assert!(OpenPurpose::ReadOnlyBlock.uses_shared_buffer_cache());
    for purpose in [
        OpenPurpose::PrivateDurableWrite,
        OpenPurpose::TempSpill,
        OpenPurpose::ExternalScan,
    ] {
        assert_eq!(purpose.cache_policy(), CachePolicy::BypassCache);
        assert!(!purpose.uses_shared_buffer_cache());
    }

    let unpins = Arc::new(AtomicUsize::new(0));
    let unpins_clone = Arc::clone(&unpins);
    let backing: Arc<[u8]> = Arc::from(&b"0123456789abcdef"[..]);
    let pin = CachedBlockPin::try_new(
        Arc::clone(&backing),
        4,
        8,
        Some(Arc::new(move || {
            unpins_clone.fetch_add(1, Ordering::SeqCst);
        })),
    )
    .unwrap();
    assert_eq!(pin.as_bytes(), b"456789ab");
    assert_eq!(pin.as_ref(), b"456789ab");
    assert_eq!(pin.len(), 8);
    assert!(!pin.is_empty());
    drop(pin);
    assert_eq!(unpins.load(Ordering::SeqCst), 1);

    // Out-of-bounds and overflow rejected
    assert_eq!(
        CachedBlockPin::try_new(Arc::clone(&backing), 10, 10, None)
            .unwrap_err()
            .kind(),
        ErrorKind::InvalidInput
    );
    assert_eq!(
        CachedBlockPin::try_new(backing, usize::MAX, 1, None)
            .unwrap_err()
            .kind(),
        ErrorKind::InvalidInput
    );
}
