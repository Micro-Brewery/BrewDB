//! Zero-copy read-only buffer pin contracts owned by `brew-vector`.
//!
//! `brew-vector` stays strictly zero-dependency on `brew-runtime`. Common downstream
//! crates (`brew-vortex` and `brew-cellar`) bridge `brew_runtime::CachedBlockPin`
//! into [`BufferPin`] or [`ErasedBufferPin`] with zero extra heap allocation.

use std::any::Any;
use std::fmt;
use std::ptr::NonNull;
use std::sync::Arc;

/// Unsafe zero-copy read-only buffer pin contract with `StableDeref` soundness guarantees.
///
/// # Safety
/// Implementors MUST uphold both invariants for the entire lifetime of `self`:
/// 1. Every call to [`Self::as_bytes`] returns the **exact same pointer address and byte length**
///    (i.e. stable dereference address, never reallocating or moving the backing slice).
/// 2. The underlying bytes remain strictly immutable and valid for reads until `self` is dropped.
///
/// Safe Rust code cannot implement this trait without acknowledging the `unsafe` soundness contract:
///
/// ```compile_fail
/// use brew_vector::BufferPin;
///
/// #[derive(Debug)]
/// struct BadPin(Vec<u8>);
///
/// impl BufferPin for BadPin {
///     fn as_bytes(&self) -> &[u8] {
///         &self.0
///     }
/// }
/// ```
pub unsafe trait BufferPin: Send + Sync + fmt::Debug + 'static {
    /// Returns the pinned immutable byte slice at a stable memory address.
    fn as_bytes(&self) -> &[u8];

    /// Returns the length in bytes of the pinned slice.
    #[inline]
    fn len(&self) -> usize {
        self.as_bytes().len()
    }

    /// Returns `true` if the pinned slice is empty.
    #[inline]
    fn is_empty(&self) -> bool {
        self.as_bytes().is_empty()
    }
}

/// Ownership-erased zero-copy read-only pin (`arrow-buffer`-style `(ptr, len, owner)`).
///
/// Eliminates vtable dispatch on `as_bytes()` hot paths and lets downstream crates wrap
/// any `Arc<Owner>` (such as `Arc<brew_runtime::CachedBlockPin>`) with zero extra allocation.
#[derive(Clone)]
pub struct ErasedBufferPin {
    ptr: NonNull<u8>,
    len: usize,
    owner: Arc<dyn Any + Send + Sync>,
}

// SAFETY: `ptr..ptr+len` points to immutable memory kept alive by `owner: Arc<dyn Any + Send + Sync>`.
unsafe impl Send for ErasedBufferPin {}
unsafe impl Sync for ErasedBufferPin {}

impl ErasedBufferPin {
    /// Wraps an immutable `Arc<[u8]>` with zero copies.
    pub fn from_arc_bytes(bytes: Arc<[u8]>) -> Self {
        let len = bytes.len();
        let ptr = NonNull::new(bytes.as_ptr().cast_mut()).expect("slice pointer is non-null");
        let owner: Arc<dyn Any + Send + Sync> = Arc::new(bytes);
        Self { ptr, len, owner }
    }

    /// Wraps an existing `Arc<P>` implementing [`BufferPin`] with zero extra allocation.
    pub fn from_pin<P: BufferPin>(pin: Arc<P>) -> Self {
        let slice = pin.as_bytes();
        let len = slice.len();
        let ptr = NonNull::new(slice.as_ptr().cast_mut()).expect("slice pointer is non-null");
        let owner: Arc<dyn Any + Send + Sync> = pin;
        Self { ptr, len, owner }
    }

    /// Constructs an ownership-erased pin from an arbitrary owner and a stable byte range.
    ///
    /// # Safety
    /// - `ptr` must be valid for immutable reads of `len` bytes for as long as `owner` is alive.
    /// - The memory range `ptr..ptr+len` must never be mutated while any clone of `owner` exists.
    pub unsafe fn from_raw_owner<O: Any + Send + Sync + 'static>(
        owner: Arc<O>,
        ptr: NonNull<u8>,
        len: usize,
    ) -> Self {
        Self { ptr, len, owner }
    }

    /// Returns the pinned read-only byte slice directly without vtable dispatch.
    #[inline]
    pub fn as_bytes(&self) -> &[u8] {
        // SAFETY: Validated on construction; kept alive and immutable by `self.owner`.
        unsafe { std::slice::from_raw_parts(self.ptr.as_ptr(), self.len) }
    }

    #[inline]
    pub const fn len(&self) -> usize {
        self.len
    }

    #[inline]
    pub const fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// Returns the strong reference count of the erased owner `Arc`.
    #[inline]
    pub fn owner_strong_count(&self) -> usize {
        Arc::strong_count(&self.owner)
    }
}

impl fmt::Debug for ErasedBufferPin {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ErasedBufferPin")
            .field("ptr", &self.ptr)
            .field("len", &self.len)
            .field("strong_count", &Arc::strong_count(&self.owner))
            .finish()
    }
}

// SAFETY: `self.ptr` and `self.len` are immutable fields kept alive by `self.owner`.
unsafe impl BufferPin for ErasedBufferPin {
    #[inline]
    fn as_bytes(&self) -> &[u8] {
        ErasedBufferPin::as_bytes(self)
    }
}
