//! Three-state `'static + Send + Sync` columnar [`Buffer<T>`] and [`Pod`] marker.
//!
//! Aligned with `docs/zh/design/vector-engine.md` §2.1–2.3:
//! - `Owned(Vec<T>)`: exclusive writable heap buffer.
//! - `Shared { page, from, len }`: immutable `Arc<Vec<T>>` window with O(1) slicing.
//! - `Pinned { ptr, len, pin }`: ownership-erased zero-copy read-only borrow of a
//!   [`BufferPin`] / [`ErasedBufferPin`] cache block with fail-closed alignment & bounds
//!   checks and cached `NonNull<T>` pointer (zero vtable dispatch on `as_slice()`).
//!
//! Zero dependency on `brew-runtime`: provides exact byte-accounting primitives
//! (`owned_bytes`, `shared_page_bytes`, `pinned_bytes`) for upper-layer
//! `MemoryReservation` tracking.

use std::any::Any;
use std::fmt;
use std::mem::{align_of, replace, size_of};
use std::ptr::NonNull;
use std::slice;
use std::sync::Arc;

use brew_common::BrewError;

/// Unsafe zero-copy read-only buffer pin contract with `StableDeref` soundness guarantees.
///
/// `brew-vector` stays strictly zero-dependency on `brew-runtime`. Common downstream
/// crates (`brew-vortex` and `brew-cellar`) bridge `brew_runtime::CachedBlockPin`
/// into [`BufferPin`] or [`ErasedBufferPin`] with zero extra heap allocation.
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
        unsafe { slice::from_raw_parts(self.ptr.as_ptr(), self.len) }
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

/// Marker trait for plain-old-data element types stored in [`Buffer<T>`].
///
/// # Safety
/// Implementors must satisfy all of the following invariants:
/// - `Copy + Send + Sync + 'static` with no drop glue and no interior mutability.
/// - Non-zero size (`size_of::<Self>() > 0`) and no uninitialized padding bytes.
/// - Every aligned byte pattern of length `size_of::<Self>()` is valid to read as
///   a value of `Self` without triggering Rust undefined behavior (higher-level
///   semantic invariants, such as `StringView` arena bounds and prefix matching,
///   are validated at construction/access time).
pub unsafe trait Pod: Copy + Send + Sync + 'static {}

// SAFETY: All primitive fixed-width scalar types have no padding, no drop glue,
// and accept every bit pattern.
unsafe impl Pod for u8 {}
unsafe impl Pod for u16 {}
unsafe impl Pod for u32 {}
unsafe impl Pod for u64 {}
unsafe impl Pod for u128 {}
unsafe impl Pod for i8 {}
unsafe impl Pod for i16 {}
unsafe impl Pod for i32 {}
unsafe impl Pod for i64 {}
unsafe impl Pod for i128 {}
unsafe impl Pod for f32 {}
unsafe impl Pod for f64 {}

#[derive(Clone)]
enum Store<T: Pod> {
    Owned(Vec<T>),
    Shared {
        page: Arc<Vec<T>>,
        from: usize,
        len: usize,
    },
    Pinned {
        /// Validated, `align_of::<T>()`-aligned pointer into `pin`'s immutable backing memory.
        ptr: NonNull<T>,
        len: usize,
        pin: ErasedBufferPin,
    },
}

/// Three-state columnar backing buffer (`Owned` / `Shared` / `Pinned`).
///
/// Always `'static + Send + Sync` to avoid lifetime contagion across Morsel
/// pipeline tasks, suspension points, and protocol streams.
#[derive(Clone)]
pub struct Buffer<T: Pod> {
    store: Store<T>,
}

// SAFETY:
// - `Owned(Vec<T>)` and `Shared { page: Arc<Vec<T>>, .. }` are `Send + Sync` because `T: Pod`
//   implies `T: Send + Sync + 'static`.
// - `Pinned { ptr, len, pin }` exposes only immutable `&[T]` reads over memory kept alive and
//   immutable by `pin: ErasedBufferPin` (`Send + Sync + 'static`).
unsafe impl<T: Pod> Send for Buffer<T> {}
unsafe impl<T: Pod> Sync for Buffer<T> {}

impl<T: Pod> Buffer<T> {
    /// Creates an empty `Owned` buffer without allocating.
    #[inline]
    pub const fn empty() -> Self {
        Self {
            store: Store::Owned(Vec::new()),
        }
    }

    /// Creates an `Owned` buffer taking ownership of `vec`.
    #[inline]
    pub const fn from_vec(vec: Vec<T>) -> Self {
        Self {
            store: Store::Owned(vec),
        }
    }

    /// Creates an `Owned` buffer by copying `slice`.
    #[inline]
    pub fn from_slice(slice: &[T]) -> Self {
        Self::from_vec(slice.to_vec())
    }

    /// Creates a `Shared` window over an existing `Arc<Vec<T>>` with fail-closed bounds checking.
    ///
    /// When `len == 0` (and `from <= page.len()`), returns [`Self::empty()`] to avoid retaining
    /// the backing `Arc` for an empty window.
    pub fn from_shared(page: Arc<Vec<T>>, from: usize, len: usize) -> Result<Self, BrewError> {
        let end = from.checked_add(len).ok_or_else(|| {
            BrewError::invalid_input(format!(
                "Buffer::from_shared overflow: from={from}, len={len}"
            ))
        })?;
        if end > page.len() {
            return Err(BrewError::invalid_input(format!(
                "Buffer::from_shared out of bounds: range {from}..{end} exceeds page len {}",
                page.len()
            )));
        }
        if len == 0 {
            return Ok(Self::empty());
        }
        Ok(Self {
            store: Store::Shared { page, from, len },
        })
    }

    /// Zero-copy read-only borrow of a [`BufferPin`] cache block.
    ///
    /// Reinterprets raw bytes in **native endianness** (BrewDB targets little-endian platforms;
    /// callers loading cross-endian files must decode into `Owned` buffers).
    ///
    /// Strictly validates:
    /// 1. `size_of::<T>() > 0`.
    /// 2. `byte_offset + len * size_of::<T>()` does not overflow and is `<= pin.as_bytes().len()`.
    /// 3. The starting pointer `pin.as_bytes().as_ptr().add(byte_offset)` is aligned to `align_of::<T>()`.
    ///
    /// When `len == 0` and alignment/bounds checks pass, returns [`Self::empty()`] immediately
    /// so zero-length slices do not keep cache blocks pinned.
    pub fn from_pin<P: BufferPin>(
        pin: Arc<P>,
        byte_offset: usize,
        len: usize,
    ) -> Result<Self, BrewError> {
        Self::from_erased_pin(ErasedBufferPin::from_pin(pin), byte_offset, len)
    }

    /// Zero-copy read-only borrow of an ownership-erased [`ErasedBufferPin`].
    ///
    /// Caches the validated `NonNull<T>` pointer so [`Self::as_slice`] runs with zero vtable
    /// dispatch. Reinterprets bytes in native endianness (little-endian).
    ///
    /// When `len == 0` and alignment/bounds checks pass, returns [`Self::empty()`] immediately
    /// so zero-length slices do not keep cache blocks pinned.
    pub fn from_erased_pin(
        pin: ErasedBufferPin,
        byte_offset: usize,
        len: usize,
    ) -> Result<Self, BrewError> {
        let elem_size = size_of::<T>();
        let elem_align = align_of::<T>();
        if elem_size == 0 {
            return Err(BrewError::invalid_input(
                "Buffer::from_erased_pin does not support zero-sized element types",
            ));
        }

        let byte_len = len.checked_mul(elem_size).ok_or_else(|| {
            BrewError::invalid_input(format!(
                "Buffer::from_erased_pin byte length overflow: len={len}, elem_size={elem_size}"
            ))
        })?;
        let end = byte_offset.checked_add(byte_len).ok_or_else(|| {
            BrewError::invalid_input(format!(
                "Buffer::from_erased_pin end offset overflow: byte_offset={byte_offset}, byte_len={byte_len}"
            ))
        })?;

        let bytes = pin.as_bytes();
        if end > bytes.len() {
            return Err(BrewError::invalid_input(format!(
                "Buffer::from_erased_pin out of bounds: byte range {byte_offset}..{end} exceeds pin len {}",
                bytes.len()
            )));
        }

        let start_addr = (bytes.as_ptr() as usize)
            .checked_add(byte_offset)
            .ok_or_else(|| {
                BrewError::invalid_input("Buffer::from_erased_pin pointer address overflow")
            })?;
        if !start_addr.is_multiple_of(elem_align) {
            return Err(BrewError::invalid_input(format!(
                "Buffer::from_erased_pin unaligned pointer: addr={start_addr:#x} (byte_offset={byte_offset}) is not aligned to {elem_align} bytes"
            )));
        }

        if len == 0 {
            return Ok(Self::empty());
        }

        // SAFETY: `byte_offset <= end <= bytes.len()`, pointer is non-null and aligned to
        // `align_of::<T>()`, and `pin` keeps the immutable backing bytes alive for the
        // lifetime of `Store::Pinned`.
        let raw_ptr = unsafe { bytes.as_ptr().add(byte_offset).cast::<T>().cast_mut() };
        let ptr = NonNull::new(raw_ptr).expect("validated slice pointer is non-null");

        Ok(Self {
            store: Store::Pinned { ptr, len, pin },
        })
    }

    /// Number of logical elements of type `T`.
    #[inline]
    pub fn len(&self) -> usize {
        match &self.store {
            Store::Owned(v) => v.len(),
            Store::Shared { len, .. } | Store::Pinned { len, .. } => *len,
        }
    }

    /// Returns `true` when the buffer contains zero elements.
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Logical byte length of the active elements (`len * size_of::<T>()`).
    #[inline]
    pub fn byte_len(&self) -> usize {
        self.len() * size_of::<T>()
    }

    /// Returns `true` if backed by an exclusive `Owned(Vec<T>)`.
    #[inline]
    pub const fn is_owned(&self) -> bool {
        matches!(self.store, Store::Owned(_))
    }

    /// Returns `true` if backed by a frozen immutable `Shared` page.
    #[inline]
    pub const fn is_shared(&self) -> bool {
        matches!(self.store, Store::Shared { .. })
    }

    /// Returns `true` if borrowing a pinned cache block.
    #[inline]
    pub const fn is_pinned(&self) -> bool {
        matches!(self.store, Store::Pinned { .. })
    }

    /// Returns the `Arc` strong reference count when in `Shared` state, or `None` otherwise.
    #[inline]
    pub fn shared_strong_count(&self) -> Option<usize> {
        match &self.store {
            Store::Shared { page, .. } => Some(Arc::strong_count(page)),
            _ => None,
        }
    }

    /// Returns the erased owner `Arc` strong reference count when `Pinned`.
    #[inline]
    pub fn pin_strong_count(&self) -> Option<usize> {
        match &self.store {
            Store::Pinned { pin, .. } => Some(pin.owner_strong_count()),
            _ => None,
        }
    }

    /// O(1) contiguous read-only element slice across all three states (zero vtable dispatch).
    #[inline]
    pub fn as_slice(&self) -> &[T] {
        match &self.store {
            Store::Owned(v) => v.as_slice(),
            Store::Shared { page, from, len } => &page[*from..*from + *len],
            Store::Pinned { ptr, len, .. } => {
                // SAFETY: `ptr` was validated in `from_erased_pin` / `slice` to be non-null,
                // aligned to `align_of::<T>()`, valid for `len` initialized `T: Pod` elements,
                // and backed by immutable memory owned by `pin` for `&self`'s lifetime.
                unsafe { slice::from_raw_parts(ptr.as_ptr(), *len) }
            }
        }
    }

    /// Zero-copy freezes an `Owned` buffer into an immutable `Shared` page for O(1) slicing.
    ///
    /// Calling `into_page` on an already `Shared` or `Pinned` buffer is a zero-copy no-op.
    #[inline]
    pub fn into_page(self) -> Self {
        match self.store {
            Store::Owned(vec) => {
                let len = vec.len();
                Self {
                    store: Store::Shared {
                        page: Arc::new(vec),
                        from: 0,
                        len,
                    },
                }
            }
            Store::Shared { .. } | Store::Pinned { .. } => self,
        }
    }

    /// Returns a sub-window `[offset .. offset + len)` of this buffer.
    ///
    /// - When `len == 0` (and `offset <= self.len()`), returns [`Self::empty()`] immediately
    ///   so 0-length slices release any `Shared` page or `Pinned` cache block handle.
    /// - `Shared`: O(1) zero-copy offset adjustment + `Arc::clone`.
    /// - `Pinned`: O(1) zero-copy pointer advance + `ErasedBufferPin::clone` (alignment
    ///   preserved because `size_of::<T>()` is always a multiple of `align_of::<T>()`).
    /// - `Owned`: copies the sub-slice (`O(len)`) into a new `Owned` buffer; call
    ///   [`Self::into_page`] first when O(1) zero-copy slicing is desired.
    pub fn slice(&self, offset: usize, len: usize) -> Result<Self, BrewError> {
        let end = offset.checked_add(len).ok_or_else(|| {
            BrewError::invalid_input(format!(
                "Buffer::slice overflow: offset={offset}, len={len}"
            ))
        })?;
        if end > self.len() {
            return Err(BrewError::invalid_input(format!(
                "Buffer::slice out of bounds: range {offset}..{end} exceeds buffer len {}",
                self.len()
            )));
        }
        if len == 0 {
            return Ok(Self::empty());
        }

        match &self.store {
            Store::Owned(v) => Ok(Self::from_vec(v[offset..end].to_vec())),
            Store::Shared { page, from, .. } => Ok(Self {
                store: Store::Shared {
                    page: Arc::clone(page),
                    from: *from + offset,
                    len,
                },
            }),
            Store::Pinned { ptr, pin, .. } => {
                // SAFETY: `offset < offset + len <= self.len()`, so advancing `ptr` by `offset`
                // stays strictly within the validated immutable pinned range and preserves alignment.
                let new_ptr = unsafe { NonNull::new_unchecked(ptr.as_ptr().add(offset)) };
                Ok(Self {
                    store: Store::Pinned {
                        ptr: new_ptr,
                        len,
                        pin: pin.clone(),
                    },
                })
            }
        }
    }

    /// Copy-on-write mutable access to the underlying `Vec<T>`:
    /// - `Owned`: zero-copy returns `&mut Vec<T>`.
    /// - `Shared`: if `Arc::strong_count == 1` and `from == 0`, zero-copy reclaims the backing
    ///   `Vec<T>` (truncating to `len`); otherwise copies the visible window into a new `Owned`.
    /// - `Pinned`: deep-copies the visible window into a new `Owned` buffer and immediately
    ///   releases the underlying [`ErasedBufferPin`].
    pub fn to_mut(&mut self) -> &mut Vec<T> {
        if !self.is_owned() {
            let prev = replace(&mut self.store, Store::Owned(Vec::new()));
            let owned = match prev {
                Store::Owned(v) => v,
                Store::Shared { page, from, len } => {
                    if from == 0 {
                        match Arc::try_unwrap(page) {
                            Ok(mut vec) => {
                                vec.truncate(len);
                                vec
                            }
                            Err(shared) => shared[..len].to_vec(),
                        }
                    } else {
                        page[from..from + len].to_vec()
                    }
                }
                Store::Pinned { ptr, len, pin } => {
                    let temp = Self {
                        store: Store::Pinned { ptr, len, pin },
                    };
                    temp.as_slice().to_vec()
                }
            };
            self.store = Store::Owned(owned);
        }

        match &mut self.store {
            Store::Owned(v) => v,
            _ => unreachable!("store was just transitioned to Owned"),
        }
    }

    /// Returns a detached buffer guaranteed not to hold any [`ErasedBufferPin`].
    ///
    /// - `Pinned`: deep-copies the active window into a new `Owned` buffer (decoupling from
    ///   `BufferManager` so the original cache block pin can be dropped).
    /// - `Shared`: O(1) `Arc::clone` (already detached from any cache pin).
    /// - `Owned`: clones into an `Owned` buffer.
    pub fn detach_pin(&self) -> Self {
        match &self.store {
            Store::Owned(v) => Self::from_vec(v.clone()),
            Store::Shared { page, from, len } => Self {
                store: Store::Shared {
                    page: Arc::clone(page),
                    from: *from,
                    len: *len,
                },
            },
            Store::Pinned { .. } => Self::from_vec(self.as_slice().to_vec()),
        }
    }

    /// Consumes `self` and detaches from any [`ErasedBufferPin`] with zero copy when already
    /// `Owned` or `Shared`.
    #[inline]
    pub fn into_detached(self) -> Self {
        match self.store {
            Store::Owned(_) | Store::Shared { .. } => self,
            Store::Pinned { .. } => Self::from_vec(self.as_slice().to_vec()),
        }
    }

    /// Detaches from any [`ErasedBufferPin`] in place, immediately dropping the underlying pin
    /// and replacing it with an `Owned` copy of the active window.
    #[inline]
    pub fn detach_pin_in_place(&mut self) {
        if self.is_pinned() {
            let owned = self.as_slice().to_vec();
            self.store = Store::Owned(owned);
        }
    }

    /// Exact allocated heap bytes owned exclusively by this buffer (`Owned` state only).
    ///
    /// Returns `0` for `Shared` and `Pinned` buffers (single-accounting rule).
    #[inline]
    pub fn owned_bytes(&self) -> usize {
        match &self.store {
            Store::Owned(v) => v.capacity() * size_of::<T>(),
            Store::Shared { .. } | Store::Pinned { .. } => 0,
        }
    }

    /// Exact allocated heap bytes of the backing immutable page (`Shared` state only).
    ///
    /// Returns `0` for `Owned` and `Pinned` buffers.
    #[inline]
    pub fn shared_page_bytes(&self) -> usize {
        match &self.store {
            Store::Shared { page, .. } => page.capacity() * size_of::<T>(),
            Store::Owned(_) | Store::Pinned { .. } => 0,
        }
    }

    /// Exact borrowed slice bytes in `Pinned` state (`len * size_of::<T>()`), or `0` otherwise.
    #[inline]
    pub fn pinned_bytes(&self) -> usize {
        match &self.store {
            Store::Pinned { len, .. } => *len * size_of::<T>(),
            Store::Owned(_) | Store::Shared { .. } => 0,
        }
    }

    /// Total backing cache-block byte length held by the [`ErasedBufferPin`] (`Pinned` state only).
    #[inline]
    pub fn pinned_backing_bytes(&self) -> usize {
        match &self.store {
            Store::Pinned { pin, .. } => pin.len(),
            Store::Owned(_) | Store::Shared { .. } => 0,
        }
    }
}

impl<T: Pod> Default for Buffer<T> {
    #[inline]
    fn default() -> Self {
        Self::empty()
    }
}

impl<T: Pod> From<Vec<T>> for Buffer<T> {
    #[inline]
    fn from(vec: Vec<T>) -> Self {
        Self::from_vec(vec)
    }
}

impl<T: Pod> AsRef<[T]> for Buffer<T> {
    #[inline]
    fn as_ref(&self) -> &[T] {
        self.as_slice()
    }
}

impl<T: Pod + PartialEq> PartialEq for Buffer<T> {
    #[inline]
    fn eq(&self, other: &Self) -> bool {
        self.as_slice() == other.as_slice()
    }
}

impl<T: Pod + Eq> Eq for Buffer<T> {}

impl<T: Pod + fmt::Debug> fmt::Debug for Buffer<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.store {
            Store::Owned(v) => f
                .debug_struct("Buffer::Owned")
                .field("len", &v.len())
                .field("capacity", &v.capacity())
                .finish(),
            Store::Shared { page, from, len } => f
                .debug_struct("Buffer::Shared")
                .field("from", from)
                .field("len", len)
                .field("page_len", &page.len())
                .field("strong_count", &Arc::strong_count(page))
                .finish(),
            Store::Pinned { ptr, len, pin } => f
                .debug_struct("Buffer::Pinned")
                .field("ptr", ptr)
                .field("len", len)
                .field("pin_len", &pin.len())
                .field("strong_count", &pin.owner_strong_count())
                .finish(),
        }
    }
}
