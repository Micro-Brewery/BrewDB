//! Zero-extra-allocation bridge from `brew_runtime::CachedBlockPin` to `brew_vector::BufferPin`.
//!
//! `brew-vortex` sits below `brew-cellar` and depends on both `brew-runtime` and `brew-vector`,
//! allowing `brew-runtime` and `brew-vector` to stay strictly mutually decoupled.

use std::ptr::NonNull;
use std::sync::Arc;

use brew_runtime::CachedBlockPin;
use brew_vector::{BufferPin, ErasedBufferPin};

/// Zero-overhead newtype adapting [`CachedBlockPin`] to [`BufferPin`].
#[derive(Debug)]
#[repr(transparent)]
pub struct CachedBlockBufferPin(pub CachedBlockPin);

// SAFETY: `CachedBlockPin` wraps an immutable `Arc<[u8]>` slice at fixed `(offset, len)`,
// so `as_bytes()` always returns the exact same stable pointer and length until dropped.
unsafe impl BufferPin for CachedBlockBufferPin {
    #[inline]
    fn as_bytes(&self) -> &[u8] {
        self.0.as_bytes()
    }
}

/// Converts an `Arc<CachedBlockPin>` directly into an ownership-erased [`ErasedBufferPin`]
/// with zero extra heap allocation and zero vtable dispatch on `as_bytes()`.
pub fn cached_pin_to_erased(pin: Arc<CachedBlockPin>) -> ErasedBufferPin {
    let slice = pin.as_bytes();
    let len = slice.len();
    let ptr = NonNull::new(slice.as_ptr().cast_mut()).expect("slice pointer is non-null");
    // SAFETY: `pin` owns an immutable `Arc<[u8]>` slice at fixed address/length for its entire lifetime.
    unsafe { ErasedBufferPin::from_raw_owner(pin, ptr, len) }
}
