//! Unified 16-byte [`StringView`] for `VARCHAR` and `BLOB` columns.
//!
//! Aligned with `docs/zh/design/vector-engine.md` §4.1:
//! - `#[repr(C, align(8))]`, 16 bytes, `Copy + Send + Sync + 'static`, 100% safe Rust.
//! - **Inline (`length <= 12`)**: `[0..length]` stores payload bytes, `[length..12]` is
//!   strictly zero-padded (`0x00`), enabling single-instruction `u128` lexicographic
//!   comparison (`inline_key()`) even with embedded `\0` bytes and arbitrary binary `BLOB`s.
//! - **Outlined (`length > 12`)**: stores 4-byte inline `prefix` + single-arena `u64`
//!   little-endian byte offset (avoiding `buf_idx` indirection and supporting `> 4 GiB` arenas).

use std::cmp::Ordering;
use std::mem::{align_of, size_of};

use brew_common::BrewError;

use crate::buffer::Pod;

/// Unified 16-byte variable-length string/binary view (`docs/zh/design/vector-engine.md` §4.1).
#[derive(Clone, Copy, Debug)]
#[repr(C, align(8))]
pub struct StringView {
    length: u32,
    payload: [u8; 12],
}

const _: () = assert!(size_of::<StringView>() == 16);
const _: () = assert!(align_of::<StringView>() == 8);

// SAFETY: `StringView` is `#[repr(C, align(8))]` containing `u32` (4B) + `[u8; 12]` (12B) = 16B
// with zero padding bytes, no drop glue, and every bit pattern is memory-safe to read as
// `{ length: u32, payload: [u8; 12] }` (semantic bounds and inline zero-padding are checked
// explicitly via `validate_against_arena` / `as_bytes`).
unsafe impl Pod for StringView {}

impl StringView {
    /// Maximum byte length stored completely inline inside the 16-byte view.
    pub const MAX_INLINE_LEN: usize = 12;

    /// Number of prefix bytes copied into every outlined view.
    pub const PREFIX_LEN: usize = 4;

    /// Constructs an empty (0-byte) inline `StringView`.
    #[inline]
    pub const fn empty() -> Self {
        Self {
            length: 0,
            payload: [0u8; 12],
        }
    }

    /// Constructs an inline `StringView` from `bytes` (`bytes.len() <= 12`).
    ///
    /// Zero-pads trailing bytes `[bytes.len()..12]` to preserve the `inline_key()` invariant.
    pub fn new_inline(bytes: &[u8]) -> Result<Self, BrewError> {
        if bytes.len() > Self::MAX_INLINE_LEN {
            return Err(BrewError::invalid_input(format!(
                "StringView::new_inline length {} exceeds MAX_INLINE_LEN ({})",
                bytes.len(),
                Self::MAX_INLINE_LEN
            )));
        }
        let mut payload = [0u8; 12];
        payload[..bytes.len()].copy_from_slice(bytes);
        Ok(Self {
            length: bytes.len() as u32,
            payload,
        })
    }

    /// Constructs an outlined `StringView` (`bytes.len() > 12`) referencing `arena_offset`.
    pub fn new_outlined(bytes: &[u8], arena_offset: u64) -> Result<Self, BrewError> {
        if bytes.len() <= Self::MAX_INLINE_LEN {
            return Err(BrewError::invalid_input(format!(
                "StringView::new_outlined requires length > {}, got {}",
                Self::MAX_INLINE_LEN,
                bytes.len()
            )));
        }
        let length = u32::try_from(bytes.len()).map_err(|_| {
            BrewError::invalid_input(format!(
                "StringView length {} exceeds u32::MAX",
                bytes.len()
            ))
        })?;
        let prefix = [bytes[0], bytes[1], bytes[2], bytes[3]];
        Self::new_outlined_from_parts(length, prefix, arena_offset)
    }

    /// Constructs an outlined `StringView` directly from `(length, prefix, arena_offset)`.
    pub fn new_outlined_from_parts(
        length: u32,
        prefix: [u8; 4],
        arena_offset: u64,
    ) -> Result<Self, BrewError> {
        if (length as usize) <= Self::MAX_INLINE_LEN {
            return Err(BrewError::invalid_input(format!(
                "StringView::new_outlined_from_parts requires length > {}, got {length}",
                Self::MAX_INLINE_LEN
            )));
        }
        let mut payload = [0u8; 12];
        payload[0..4].copy_from_slice(&prefix);
        payload[4..12].copy_from_slice(&arena_offset.to_le_bytes());
        Ok(Self { length, payload })
    }

    /// Appends `bytes` to `arena` only if `bytes.len() > 12`, returning an inline or outlined view.
    pub fn from_bytes_with_arena(bytes: &[u8], arena: &mut Vec<u8>) -> Result<Self, BrewError> {
        if bytes.len() <= Self::MAX_INLINE_LEN {
            return Self::new_inline(bytes);
        }
        let offset = u64::try_from(arena.len())
            .map_err(|_| BrewError::invalid_input("StringView arena offset exceeds u64::MAX"))?;
        let view = Self::new_outlined(bytes, offset)?;
        arena.extend_from_slice(bytes);
        Ok(view)
    }

    /// Byte length of the referenced string or binary payload.
    #[inline]
    pub const fn len(&self) -> usize {
        self.length as usize
    }

    /// Returns `true` if `len() == 0`.
    #[inline]
    pub const fn is_empty(&self) -> bool {
        self.length == 0
    }

    /// Returns `true` if the payload is stored inline (`len <= 12`).
    #[inline]
    pub const fn is_inline(&self) -> bool {
        (self.length as usize) <= Self::MAX_INLINE_LEN
    }

    /// Returns the inline payload bytes if `is_inline()`, or `None` if outlined.
    #[inline]
    pub fn inline_bytes(&self) -> Option<&[u8]> {
        if self.is_inline() {
            Some(&self.payload[..self.len()])
        } else {
            None
        }
    }

    /// Returns a big-endian `u128` sort key 100% order-equivalent to `&[u8]` lexicographic
    /// comparison when `length <= 12` (including embedded `\0` and arbitrary non-UTF-8 `BLOB`s).
    ///
    /// Layout: `(be_u128(payload[0..12]) << 32) | (length as u128)`.
    #[inline]
    pub const fn inline_key(&self) -> Option<u128> {
        if !self.is_inline() {
            return None;
        }
        let be = [
            0,
            0,
            0,
            0,
            self.payload[0],
            self.payload[1],
            self.payload[2],
            self.payload[3],
            self.payload[4],
            self.payload[5],
            self.payload[6],
            self.payload[7],
            self.payload[8],
            self.payload[9],
            self.payload[10],
            self.payload[11],
        ];
        Some((u128::from_be_bytes(be) << 32) | (self.length as u128))
    }

    /// Returns the first 4 bytes (zero-padded for strings shorter than 4 bytes).
    #[inline]
    pub const fn prefix(&self) -> [u8; 4] {
        [
            self.payload[0],
            self.payload[1],
            self.payload[2],
            self.payload[3],
        ]
    }

    /// Returns the first 4 bytes interpreted as a big-endian `u32` for fast prefix rejection.
    #[inline]
    pub const fn prefix_be(&self) -> u32 {
        u32::from_be_bytes(self.prefix())
    }

    /// Returns the single-arena `u64` byte offset when outlined, or `None` when inline.
    #[inline]
    pub const fn arena_offset(&self) -> Option<u64> {
        if self.is_inline() {
            return None;
        }
        Some(u64::from_le_bytes([
            self.payload[4],
            self.payload[5],
            self.payload[6],
            self.payload[7],
            self.payload[8],
            self.payload[9],
            self.payload[10],
            self.payload[11],
        ]))
    }

    /// Attempts to determine the exact byte-lexicographic ordering without dereferencing any arena.
    ///
    /// - Both inline: always returns `Some(Ordering)` via single `u128` comparison.
    /// - Otherwise: compares 4-byte `prefix_be()`; returns `Some(Ordering)` whenever prefixes
    ///   differ, and `None` only when prefixes match and an arena read is required.
    #[inline]
    pub fn known_order(&self, other: &Self) -> Option<Ordering> {
        if let (Some(a), Some(b)) = (self.inline_key(), other.inline_key()) {
            return Some(a.cmp(&b));
        }
        match self.prefix_be().cmp(&other.prefix_be()) {
            Ordering::Equal => None,
            ord => Some(ord),
        }
    }

    /// Validates this view's bounds and inline zero-padding against an arena byte length `arena_len`.
    ///
    /// Note: does **not** verify that an outlined view's 4-byte `prefix` matches the arena bytes;
    /// prefer [`Self::validate_against_arena`] whenever `&[u8]` is available.
    pub fn validate_bounds(&self, arena_len: usize) -> Result<(), BrewError> {
        if self.is_inline() {
            if self.payload[self.len()..Self::MAX_INLINE_LEN]
                .iter()
                .any(|&b| b != 0)
            {
                return Err(BrewError::corruption(format!(
                    "inline StringView (len={}) has non-zero trailing padding bytes",
                    self.length
                )));
            }
            return Ok(());
        }

        let offset = self.arena_offset().expect("checked !is_inline");
        let start = usize::try_from(offset).map_err(|_| {
            BrewError::invalid_input(format!(
                "outlined StringView arena_offset {offset} exceeds platform usize::MAX"
            ))
        })?;
        let end = start.checked_add(self.len()).ok_or_else(|| {
            BrewError::invalid_input(format!(
                "outlined StringView range overflow: offset={start}, len={}",
                self.length
            ))
        })?;
        if end > arena_len {
            return Err(BrewError::invalid_input(format!(
                "outlined StringView range {start}..{end} exceeds arena length {arena_len}"
            )));
        }
        Ok(())
    }

    /// Validates this view's full invariants against `arena`:
    /// - Inline views must have zeroed trailing padding `[len..12]`.
    /// - Outlined views must have `arena_offset + len <= arena.len()` AND their 4-byte inline
    ///   `prefix` must exactly match `&arena[start..start + 4]` (preventing silent mis-ordering
    ///   in [`Self::known_order`] / [`Self::cmp_bytes`]).
    pub fn validate_against_arena(&self, arena: &[u8]) -> Result<(), BrewError> {
        self.validate_bounds(arena.len())?;
        if !self.is_inline() {
            let start = self.arena_offset().expect("checked !is_inline") as usize;
            let actual_prefix = &arena[start..start + Self::PREFIX_LEN];
            if actual_prefix != self.prefix().as_slice() {
                return Err(BrewError::corruption(format!(
                    "outlined StringView prefix {:?} does not match arena bytes {:?} at offset {start}",
                    self.prefix(),
                    actual_prefix
                )));
            }
        }
        Ok(())
    }

    /// Resolves this view to its byte slice, borrowing either the inline payload or `arena`.
    pub fn as_bytes<'a>(&'a self, arena: &'a [u8]) -> Result<&'a [u8], BrewError> {
        if self.is_inline() {
            return Ok(&self.payload[..self.len()]);
        }
        let offset = self.arena_offset().expect("checked !is_inline");
        let start = usize::try_from(offset).map_err(|_| {
            BrewError::invalid_input(format!(
                "outlined StringView arena_offset {offset} exceeds platform usize::MAX"
            ))
        })?;
        let end = start.checked_add(self.len()).ok_or_else(|| {
            BrewError::invalid_input(format!(
                "outlined StringView range overflow: offset={start}, len={}",
                self.length
            ))
        })?;
        arena.get(start..end).ok_or_else(|| {
            BrewError::invalid_input(format!(
                "outlined StringView range {start}..{end} exceeds arena length {}",
                arena.len()
            ))
        })
    }

    /// Resolves this view and validates it as UTF-8 (`VARCHAR`).
    pub fn as_str<'a>(&'a self, arena: &'a [u8]) -> Result<&'a str, BrewError> {
        let bytes = self.as_bytes(arena)?;
        std::str::from_utf8(bytes)
            .map_err(|e| BrewError::type_error(format!("invalid UTF-8 in StringView: {e}")))
    }

    /// Compares two views in exact byte-lexicographic order, taking the zero-arena-read
    /// [`Self::known_order`] fast path whenever possible.
    pub fn cmp_bytes(
        &self,
        other: &Self,
        self_arena: &[u8],
        other_arena: &[u8],
    ) -> Result<Ordering, BrewError> {
        if let Some(ord) = self.known_order(other) {
            return Ok(ord);
        }
        let a = self.as_bytes(self_arena)?;
        let b = other.as_bytes(other_arena)?;
        Ok(a.cmp(b))
    }
}

impl Default for StringView {
    #[inline]
    fn default() -> Self {
        Self::empty()
    }
}
