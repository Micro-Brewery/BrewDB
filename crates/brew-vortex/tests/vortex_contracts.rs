//! Contract tests for `brew-vortex` physical stats and zero-copy `CachedBlockPin -> BufferPin` bridge.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use brew_runtime::CachedBlockPin;
use brew_vector::BufferPin;
use brew_vortex::{CachedBlockBufferPin, VortexFileStats, cached_pin_to_erased};

#[test]
fn vortex_file_stats_and_cached_block_pin_bridge() {
    let stats = VortexFileStats {
        row_count: 122_880,
        uncompressed_bytes: Some(1_048_576),
        on_disk_bytes: 131_072,
    };
    assert_eq!(stats.row_count, 122_880);
    assert_eq!(stats.on_disk_bytes, 131_072);

    // Bridge via CachedBlockBufferPin newtype
    let unpins = Arc::new(AtomicUsize::new(0));
    let u1 = Arc::clone(&unpins);
    let raw_pin = CachedBlockPin::from_arc(
        Arc::from(&b"vortex-block-bytes"[..]),
        Some(Arc::new(move || {
            u1.fetch_add(1, Ordering::SeqCst);
        })),
    );
    let bridged: Arc<dyn BufferPin> = Arc::new(CachedBlockBufferPin(raw_pin));
    assert_eq!(bridged.as_bytes(), b"vortex-block-bytes");
    assert_eq!(bridged.len(), 18);
    drop(bridged);
    assert_eq!(unpins.load(Ordering::SeqCst), 1);

    // Bridge via ownership-erased ErasedBufferPin (zero extra heap allocation)
    let u2 = Arc::clone(&unpins);
    let raw_pin2 = Arc::new(CachedBlockPin::from_arc(
        Arc::from(&b"erased-vortex-block"[..]),
        Some(Arc::new(move || {
            u2.fetch_add(1, Ordering::SeqCst);
        })),
    ));
    let erased = cached_pin_to_erased(raw_pin2);
    assert_eq!(erased.as_bytes(), b"erased-vortex-block");
    let erased_clone = erased.clone();
    drop(erased);
    assert_eq!(unpins.load(Ordering::SeqCst), 1);
    drop(erased_clone);
    assert_eq!(unpins.load(Ordering::SeqCst), 2);
}
