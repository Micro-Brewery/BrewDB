//! Zero-copy read-only cache buffer pin contract ([`RawBufferPin`]).
//!
//! Decouples `brew-vector` from `brew-runtime`: `BufferManager` in `brew-runtime`
//! implements `RawBufferPin`, while `brew-vector` holds `Arc<dyn RawBufferPin>`
//! to borrow cached pages without pulling in pools, eviction, or I/O dependencies.

use std::alloc::{Layout, alloc, dealloc, handle_alloc_error};
use std::fmt;
use std::ptr::NonNull;
use std::sync::Arc;

use crate::error::BrewError;

/// Minimal zero-copy read-only buffer pin contract shared across Layer 0.
///
/// Dropping the implementor automatically unpins the underlying cache entry
/// (for example in `brew-runtime::BufferManager`).
pub trait RawBufferPin: Send + Sync + fmt::Debug + 'static {
    /// Returns the pinned read-only byte slice.
    fn as_bytes(&self) -> &[u8];

    /// Alias for [`Self::as_bytes`] for slice-oriented callers.
    #[inline]
    fn as_slice(&self) -> &[u8] {
        self.as_bytes()
    }

    /// Returns the length in bytes of the pinned slice.
    #[inline]
    fn len(&self) -> usize {
        self.as_bytes().len()
    }

    /// Returns `true` if the pinned slice has zero length.
    #[inline]
    fn is_empty(&self) -> bool {
        self.as_bytes().is_empty()
    }

    /// Returns the guaranteed byte alignment (power of two) of the starting pointer.
    #[inline]
    fn alignment(&self) -> usize {
        let addr = self.as_bytes().as_ptr() as usize;
        if addr == 0 {
            1
        } else {
            1usize << addr.trailing_zeros().min(usize::BITS - 1)
        }
    }
}

/// Lightweight [`RawBufferPin`] backed by an immutable `Arc<[u8]>`.
///
/// Useful for in-memory backends, tests, and standalone codecs.
#[derive(Clone)]
pub struct ArcBytesPin {
    bytes: Arc<[u8]>,
}

impl ArcBytesPin {
    #[inline]
    pub fn from_arc(bytes: Arc<[u8]>) -> Self {
        Self { bytes }
    }

    #[inline]
    pub fn from_vec(vec: Vec<u8>) -> Self {
        Self {
            bytes: Arc::from(vec),
        }
    }

    #[inline]
    pub fn from_slice(slice: &[u8]) -> Self {
        Self {
            bytes: Arc::from(slice),
        }
    }
}

impl fmt::Debug for ArcBytesPin {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ArcBytesPin")
            .field("len", &self.bytes.len())
            .field("alignment", &self.alignment())
            .finish()
    }
}

impl RawBufferPin for ArcBytesPin {
    #[inline]
    fn as_bytes(&self) -> &[u8] {
        &self.bytes
    }
}

/// Read-only [`RawBufferPin`] backed by a heap buffer aligned to an explicit
/// power-of-two boundary (e.g. 64 B for SIMD or 4096 B for `O_DIRECT`).
pub struct AlignedBytesPin {
    ptr: NonNull<u8>,
    len: usize,
    alignment: usize,
}

// SAFETY: `AlignedBytesPin` exclusively owns its immutable heap allocation and
// exposes only `&[u8]` read-only references.
unsafe impl Send for AlignedBytesPin {}
unsafe impl Sync for AlignedBytesPin {}

impl AlignedBytesPin {
    /// Copies `data` into a freshly allocated buffer aligned to `alignment` bytes.
    ///
    /// Fails with [`crate::ErrorKind::InvalidInput`] if `alignment` is not a power of two
    /// or if the requested layout overflows `isize::MAX`.
    pub fn from_slice(data: &[u8], alignment: usize) -> Result<Self, BrewError> {
        if !alignment.is_power_of_two() {
            return Err(BrewError::invalid_input(format!(
                "AlignedBytesPin alignment must be a power of two, got {alignment}"
            )));
        }

        let len = data.len();
        if len == 0 {
            // SAFETY: `alignment` is a non-zero power of two, so it is a valid
            // aligned dangling pointer for a zero-length slice.
            let ptr = NonNull::new(std::ptr::without_provenance_mut::<u8>(alignment))
                .expect("power-of-two alignment is non-zero");
            return Ok(Self {
                ptr,
                len: 0,
                alignment,
            });
        }

        let layout = Layout::from_size_align(len, alignment).map_err(|e| {
            BrewError::invalid_input(format!(
                "invalid AlignedBytesPin layout (len={len}, align={alignment}): {e}"
            ))
        })?;

        // SAFETY: `layout.size() > 0` because `len > 0`.
        let raw = unsafe { alloc(layout) };
        let Some(ptr) = NonNull::new(raw) else {
            handle_alloc_error(layout);
        };

        // SAFETY: `ptr` points to `len` writable, non-overlapping bytes matching `data`.
        unsafe {
            std::ptr::copy_nonoverlapping(data.as_ptr(), ptr.as_ptr(), len);
        }

        Ok(Self {
            ptr,
            len,
            alignment,
        })
    }
}

impl Drop for AlignedBytesPin {
    fn drop(&mut self) {
        if self.len > 0 {
            // SAFETY: `Layout::from_size_align` succeeded during construction with the exact same `len` and `alignment`.
            let layout = unsafe { Layout::from_size_align_unchecked(self.len, self.alignment) };
            // SAFETY: `self.ptr` was allocated via `std::alloc::alloc(layout)`.
            unsafe { dealloc(self.ptr.as_ptr(), layout) };
        }
    }
}

impl fmt::Debug for AlignedBytesPin {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AlignedBytesPin")
            .field("len", &self.len)
            .field("alignment", &self.alignment)
            .finish()
    }
}

impl RawBufferPin for AlignedBytesPin {
    #[inline]
    fn as_bytes(&self) -> &[u8] {
        // SAFETY: `self.ptr` is non-null, aligned to `self.alignment`, and valid for `self.len` immutable bytes.
        unsafe { std::slice::from_raw_parts(self.ptr.as_ptr(), self.len) }
    }

    #[inline]
    fn alignment(&self) -> usize {
        self.alignment
    }
}
