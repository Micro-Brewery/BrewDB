//! Three-state [`Validity`], bit-aligned [`Bitmap`], and register-resident
//! `Copy` view [`Live<'l>`].
//!
//! Aligned with `docs/zh/design/vector-engine.md` §3.1–3.2:
//! - LSB-first bit packing (`bit = 1` means valid / non-NULL, `bit = 0` means NULL).
//! - Canonical self-built bitmaps zero-pad trailing bits beyond `len` in the final `u64` word.
//! - [`Validity::normalize`] automatically collapses all-1 masks to [`Validity::AllValid`]
//!   and all-0 masks to [`Validity::AllInvalid`].
//! - [`Live<'l>`] is a compact `Copy` view (24 bytes on 64-bit) designed to hoist the
//!   three-way branch outside tight row loops and eliminate compiler aliasing reloads.

use brew_common::BrewError;

use crate::buffer::Buffer;

/// Returns a bitmask with the lowest `bits` bits set (`0..64`).
#[inline]
pub(crate) const fn low_bits_mask(bits: usize) -> u64 {
    if bits == 0 {
        0
    } else if bits >= 64 {
        u64::MAX
    } else {
        (1u64 << bits) - 1
    }
}

/// LSB-first bit-packed boolean / validity bitmap backed by a three-state [`Buffer<u64>`].
///
/// Supports O(1) arbitrary-bit-offset slicing and zero-copy borrowing of `Pinned` cache blocks.
#[derive(Debug, Clone)]
pub struct Bitmap {
    words: Buffer<u64>,
    bit_offset: usize,
    len: usize,
}

impl Bitmap {
    /// Number of `u64` words required to store `num_bits` bits starting at bit offset 0.
    #[inline]
    pub const fn word_count(num_bits: usize) -> usize {
        num_bits.div_ceil(64)
    }

    /// Constructs a bitmap from an existing [`Buffer<u64>`], `bit_offset`, and logical `len`.
    ///
    /// Fails closed if `bit_offset + len` overflows or exceeds `words.len() * 64`.
    pub fn from_buffer(
        words: Buffer<u64>,
        bit_offset: usize,
        len: usize,
    ) -> Result<Self, BrewError> {
        let end_bit = bit_offset.checked_add(len).ok_or_else(|| {
            BrewError::invalid_input(format!(
                "Bitmap::from_buffer bit range overflow: bit_offset={bit_offset}, len={len}"
            ))
        })?;
        let capacity_bits = words.len().checked_mul(64).ok_or_else(|| {
            BrewError::invalid_input("Bitmap::from_buffer word capacity overflow")
        })?;
        if end_bit > capacity_bits {
            return Err(BrewError::invalid_input(format!(
                "Bitmap::from_buffer out of bounds: bit range {bit_offset}..{end_bit} exceeds {capacity_bits} backing bits"
            )));
        }
        Ok(Self {
            words,
            bit_offset,
            len,
        })
    }

    /// Constructs a canonical bitmap from owned `u64` words, clearing any trailing padding bits
    /// beyond `len` in the final word.
    pub fn from_words(mut words: Vec<u64>, len: usize) -> Result<Self, BrewError> {
        let needed = Self::word_count(len);
        if words.len() < needed {
            return Err(BrewError::invalid_input(format!(
                "Bitmap::from_words requires at least {needed} word(s) for len={len}, got {}",
                words.len()
            )));
        }
        words.truncate(needed);
        let rem = len % 64;
        if rem != 0
            && let Some(last) = words.last_mut()
        {
            *last &= low_bits_mask(rem);
        }
        Ok(Self {
            words: Buffer::from_vec(words),
            bit_offset: 0,
            len,
        })
    }

    /// Creates a canonical bitmap of `len` bits all set to `1` (trailing padding zeroed).
    pub fn new_all_set(len: usize) -> Self {
        let word_len = Self::word_count(len);
        let mut words = vec![u64::MAX; word_len];
        let rem = len % 64;
        if rem != 0
            && let Some(last) = words.last_mut()
        {
            *last = low_bits_mask(rem);
        }
        Self {
            words: Buffer::from_vec(words),
            bit_offset: 0,
            len,
        }
    }

    /// Creates a canonical bitmap of `len` bits all set to `0`.
    pub fn new_all_unset(len: usize) -> Self {
        Self {
            words: Buffer::from_vec(vec![0u64; Self::word_count(len)]),
            bit_offset: 0,
            len,
        }
    }

    /// Packs a slice of booleans into a canonical LSB-first bitmap.
    pub fn from_bools(bools: &[bool]) -> Self {
        let len = bools.len();
        let mut words = vec![0u64; Self::word_count(len)];
        for (i, &b) in bools.iter().enumerate() {
            if b {
                words[i / 64] |= 1u64 << (i % 64);
            }
        }
        Self {
            words: Buffer::from_vec(words),
            bit_offset: 0,
            len,
        }
    }

    /// Number of logical bits in this bitmap.
    #[inline]
    pub const fn len(&self) -> usize {
        self.len
    }

    /// Returns `true` if `len == 0`.
    #[inline]
    pub const fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// Starting bit offset inside [`Self::words`].
    #[inline]
    pub const fn bit_offset(&self) -> usize {
        self.bit_offset
    }

    /// Underlying `u64` words slice.
    ///
    /// Note: trailing padding bits beyond `len % 64` in the final word are guaranteed zeroed
    /// only for canonical self-built bitmaps (`from_words`, `new_all_set`, `new_all_unset`,
    /// `from_bools`, `and`). Callers inspecting raw words from `from_buffer` or `Pinned`
    /// bitmaps MUST mask the final word with `len % 64`.
    #[inline]
    pub fn words(&self) -> &[u64] {
        self.words.as_slice()
    }

    /// Underlying three-state [`Buffer<u64>`].
    #[inline]
    pub const fn buffer(&self) -> &Buffer<u64> {
        &self.words
    }

    /// Returns the bit at `index`, or `None` if `index >= self.len()`.
    #[inline]
    pub fn get(&self, index: usize) -> Option<bool> {
        if index >= self.len {
            return None;
        }
        let bit_idx = self.bit_offset + index;
        let word = self.words.as_slice()[bit_idx / 64];
        Some(((word >> (bit_idx % 64)) & 1) != 0)
    }

    /// Sets the bit at `index` (COW if `Shared` or `Pinned`).
    pub fn set(&mut self, index: usize, value: bool) -> Result<(), BrewError> {
        if index >= self.len {
            return Err(BrewError::invalid_input(format!(
                "Bitmap::set index {index} out of bounds for len {}",
                self.len
            )));
        }
        let bit_idx = self.bit_offset + index;
        let word = &mut self.words.to_mut()[bit_idx / 64];
        let mask = 1u64 << (bit_idx % 64);
        if value {
            *word |= mask;
        } else {
            *word &= !mask;
        }
        Ok(())
    }

    /// Counts the number of set (`1`) bits using hardware `POPCNT`, handling arbitrary `bit_offset`.
    pub fn count_ones(&self) -> usize {
        count_ones_slice(self.words.as_slice(), self.bit_offset, self.len)
    }

    /// Counts the number of unset (`0`) bits.
    #[inline]
    pub fn count_zeros(&self) -> usize {
        self.len - self.count_ones()
    }

    /// O(1) zero-copy sub-bitmap over `[offset .. offset + len)`.
    pub fn slice(&self, offset: usize, len: usize) -> Result<Self, BrewError> {
        let end = offset.checked_add(len).ok_or_else(|| {
            BrewError::invalid_input(format!(
                "Bitmap::slice overflow: offset={offset}, len={len}"
            ))
        })?;
        if end > self.len {
            return Err(BrewError::invalid_input(format!(
                "Bitmap::slice out of bounds: range {offset}..{end} exceeds bitmap len {}",
                self.len
            )));
        }
        if len == 0 {
            return Ok(Self {
                words: Buffer::empty(),
                bit_offset: 0,
                len: 0,
            });
        }
        let total_offset = self.bit_offset + offset;
        let word_skip = total_offset / 64;
        let rem_bit_offset = total_offset % 64;
        let needed_words = (rem_bit_offset + len).div_ceil(64);
        let sliced_words = self.words.slice(word_skip, needed_words)?;
        Ok(Self {
            words: sliced_words,
            bit_offset: rem_bit_offset,
            len,
        })
    }

    /// Word-level bitwise conjunction (`self & other`), producing a canonical `bit_offset == 0` bitmap.
    pub fn and(&self, other: &Self) -> Result<Self, BrewError> {
        if self.len != other.len {
            return Err(BrewError::invalid_input(format!(
                "Bitmap::and length mismatch: {} vs {}",
                self.len, other.len
            )));
        }
        let len = self.len;
        let out_words_len = Self::word_count(len);
        if out_words_len == 0 {
            return Ok(Self::new_all_unset(0));
        }

        let lhs = self.words.as_slice();
        let rhs = other.words.as_slice();
        let mut out = Vec::with_capacity(out_words_len);

        if self.bit_offset.is_multiple_of(64) && other.bit_offset.is_multiple_of(64) {
            let l_start = self.bit_offset / 64;
            let r_start = other.bit_offset / 64;
            for w in 0..out_words_len {
                out.push(lhs[l_start + w] & rhs[r_start + w]);
            }
        } else {
            for w in 0..out_words_len {
                let lw = load_aligned_word(lhs, self.bit_offset, w);
                let rw = load_aligned_word(rhs, other.bit_offset, w);
                out.push(lw & rw);
            }
        }

        let rem = len % 64;
        if rem != 0
            && let Some(last) = out.last_mut()
        {
            *last &= low_bits_mask(rem);
        }

        Ok(Self {
            words: Buffer::from_vec(out),
            bit_offset: 0,
            len,
        })
    }

    /// Freezes owned backing words into a `Shared` page for O(1) slicing.
    #[inline]
    pub fn into_page(self) -> Self {
        Self {
            words: self.words.into_page(),
            bit_offset: self.bit_offset,
            len: self.len,
        }
    }

    /// Returns `true` if backed by a `Pinned` cache block.
    #[inline]
    pub const fn is_pinned(&self) -> bool {
        self.words.is_pinned()
    }

    /// Returns a detached clone guaranteed not to hold an [`crate::ErasedBufferPin`].
    #[inline]
    pub fn detach_pin(&self) -> Self {
        Self {
            words: self.words.detach_pin(),
            bit_offset: self.bit_offset,
            len: self.len,
        }
    }

    /// Detaches from any [`crate::ErasedBufferPin`] in place.
    #[inline]
    pub fn detach_pin_in_place(&mut self) {
        self.words.detach_pin_in_place();
    }

    /// Exact owned heap capacity bytes.
    #[inline]
    pub fn owned_bytes(&self) -> usize {
        self.words.owned_bytes()
    }

    /// Exact backing shared page bytes.
    #[inline]
    pub fn shared_page_bytes(&self) -> usize {
        self.words.shared_page_bytes()
    }

    /// Exact borrowed pinned slice bytes.
    #[inline]
    pub fn pinned_bytes(&self) -> usize {
        self.words.pinned_bytes()
    }
}

impl PartialEq for Bitmap {
    fn eq(&self, other: &Self) -> bool {
        if self.len != other.len {
            return false;
        }
        let words_len = Self::word_count(self.len);
        if words_len == 0 {
            return true;
        }
        let lhs = self.words.as_slice();
        let rhs = other.words.as_slice();
        let rem = self.len % 64;
        for w in 0..words_len {
            let mut lw = load_aligned_word(lhs, self.bit_offset, w);
            let mut rw = load_aligned_word(rhs, other.bit_offset, w);
            if w + 1 == words_len && rem != 0 {
                let mask = low_bits_mask(rem);
                lw &= mask;
                rw &= mask;
            }
            if lw != rw {
                return false;
            }
        }
        true
    }
}

impl Eq for Bitmap {}

/// Extracts logical 64-bit word `word_idx` starting at `bit_offset`.
#[inline]
fn load_aligned_word(words: &[u64], bit_offset: usize, word_idx: usize) -> u64 {
    let base_word = (bit_offset / 64) + word_idx;
    let shift = bit_offset % 64;
    if shift == 0 {
        words.get(base_word).copied().unwrap_or(0)
    } else {
        let lo = words.get(base_word).copied().unwrap_or(0) >> shift;
        let hi = words.get(base_word + 1).copied().unwrap_or(0) << (64 - shift);
        lo | hi
    }
}

/// Exact `POPCNT` over `[bit_offset .. bit_offset + len)` inside `words`.
#[inline]
fn count_ones_slice(words: &[u64], bit_offset: usize, len: usize) -> usize {
    if len == 0 {
        return 0;
    }

    let first_word = bit_offset / 64;
    let start_bit = bit_offset % 64;

    if start_bit == 0 {
        let full_words = len / 64;
        let rem_bits = len % 64;
        let mut ones = 0usize;
        for &w in &words[first_word..first_word + full_words] {
            ones += w.count_ones() as usize;
        }
        if rem_bits != 0 {
            let last = words[first_word + full_words] & low_bits_mask(rem_bits);
            ones += last.count_ones() as usize;
        }
        return ones;
    }

    // Unaligned starting bit offset.
    let first_avail = 64 - start_bit;
    if len <= first_avail {
        let masked = (words[first_word] >> start_bit) & low_bits_mask(len);
        return masked.count_ones() as usize;
    }

    let mut ones = (words[first_word] >> start_bit).count_ones() as usize;
    let remaining = len - first_avail;
    let full_words = remaining / 64;
    let rem_bits = remaining % 64;
    let mid_start = first_word + 1;
    for &w in &words[mid_start..mid_start + full_words] {
        ones += w.count_ones() as usize;
    }
    if rem_bits != 0 {
        let last = words[mid_start + full_words] & low_bits_mask(rem_bits);
        ones += last.count_ones() as usize;
    }
    ones
}

/// Column-level three-state NULL validity representation (`docs/zh/design/vector-engine.md` §3.1).
///
/// - `AllValid`: zero-allocation sentinel — no NULLs in the column.
/// - `AllInvalid`: zero-allocation sentinel — every row in the column is NULL.
/// - `Mask(Bitmap)`: per-row LSB-first bitmap (`1` = valid, `0` = NULL).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Validity {
    /// Zero-allocation sentinel: every row is valid (non-NULL).
    AllValid,
    /// Zero-allocation sentinel: every row is invalid (NULL).
    AllInvalid,
    /// Per-row LSB-first validity bitmap (`1` = valid, `0` = NULL).
    Mask(Bitmap),
}

impl Validity {
    /// Convenience alias for [`Validity::AllValid`].
    #[inline]
    pub const fn all_valid() -> Self {
        Self::AllValid
    }

    /// Convenience alias for [`Validity::AllInvalid`] (all rows NULL).
    #[inline]
    pub const fn all_null() -> Self {
        Self::AllInvalid
    }

    /// Builds a normalized [`Validity`] from a boolean slice (`true` = valid, `false` = NULL).
    ///
    /// Automatically collapses all-true slices to [`Validity::AllValid`] and all-false
    /// non-empty slices to [`Validity::AllInvalid`].
    pub fn from_bools(bools: &[bool]) -> Self {
        if bools.is_empty() {
            return Self::AllValid;
        }
        let mut v = Self::Mask(Bitmap::from_bools(bools));
        v.normalize(bools.len());
        v
    }

    /// Wraps a [`Bitmap`] and immediately collapses all-1 / all-0 masks via [`Self::normalize`].
    pub fn from_bitmap(bitmap: Bitmap) -> Self {
        let len = bitmap.len();
        let mut v = Self::Mask(bitmap);
        v.normalize(len);
        v
    }

    /// Returns `true` if represented by the [`Validity::AllValid`] sentinel.
    #[inline]
    pub const fn is_all_valid(&self) -> bool {
        matches!(self, Self::AllValid)
    }

    /// Returns `true` if represented by the [`Validity::AllInvalid`] sentinel.
    #[inline]
    pub const fn is_all_invalid(&self) -> bool {
        matches!(self, Self::AllInvalid)
    }

    /// Alias for [`Self::is_all_invalid`].
    #[inline]
    pub const fn is_all_null(&self) -> bool {
        self.is_all_invalid()
    }

    /// Returns the underlying [`Bitmap`] if in [`Validity::Mask`] state.
    #[inline]
    pub const fn as_bitmap(&self) -> Option<&Bitmap> {
        match self {
            Self::Mask(bm) => Some(bm),
            _ => None,
        }
    }

    /// Validates that any `Mask(Bitmap)` matches the expected logical `len`.
    pub fn validate_len(&self, len: usize) -> Result<(), BrewError> {
        if let Self::Mask(bm) = self
            && bm.len() != len
        {
            return Err(BrewError::invalid_input(format!(
                "Validity bitmap length {} does not match vector length {len}",
                bm.len()
            )));
        }
        Ok(())
    }

    /// Returns whether row `index` is valid (`true`) or NULL (`false`), or `None` if `index >= len`.
    #[inline]
    pub fn is_valid(&self, index: usize, len: usize) -> Option<bool> {
        if index >= len {
            return None;
        }
        match self {
            Self::AllValid => Some(true),
            Self::AllInvalid => Some(false),
            Self::Mask(bm) => bm.get(index),
        }
    }

    /// Sets the validity of row `index` for a column of length `len`, materializing a
    /// bitmap if transitioning from a sentinel state.
    pub fn set(&mut self, index: usize, len: usize, valid: bool) -> Result<(), BrewError> {
        if index >= len {
            return Err(BrewError::invalid_input(format!(
                "Validity::set index {index} out of bounds for len {len}"
            )));
        }
        match self {
            Self::AllValid if valid => Ok(()),
            Self::AllInvalid if !valid => Ok(()),
            Self::AllValid => {
                let mut bm = Bitmap::new_all_set(len);
                bm.set(index, false)?;
                *self = Self::Mask(bm);
                Ok(())
            }
            Self::AllInvalid => {
                let mut bm = Bitmap::new_all_unset(len);
                bm.set(index, true)?;
                *self = Self::Mask(bm);
                Ok(())
            }
            Self::Mask(bm) => {
                if bm.len() != len {
                    return Err(BrewError::invalid_input(format!(
                        "Validity::set bitmap len {} does not match expected len {len}",
                        bm.len()
                    )));
                }
                bm.set(index, valid)
            }
        }
    }

    /// Number of valid (non-NULL) rows for a column of length `len`.
    #[inline]
    pub fn valid_count(&self, len: usize) -> usize {
        match self {
            Self::AllValid => len,
            Self::AllInvalid => 0,
            Self::Mask(bm) => bm.count_ones(),
        }
    }

    /// Number of NULL (invalid) rows for a column of length `len`.
    #[inline]
    pub fn null_count(&self, len: usize) -> usize {
        len - self.valid_count(len)
    }

    /// Collapses a [`Validity`] to its canonical sentinel form for `len` rows:
    /// - When `len == 0`, collapses **both** `Mask` and `AllInvalid` to [`Validity::AllValid`]
    ///   so every 0-row vector shares a single canonical validity state.
    /// - When `len > 0`, collapses all-1 `Mask` to [`Validity::AllValid`] and all-0 `Mask` to
    ///   [`Validity::AllInvalid`].
    pub fn normalize(&mut self, len: usize) {
        if len == 0 {
            *self = Self::AllValid;
            return;
        }
        if let Self::Mask(bm) = self {
            let valid = bm.count_ones();
            if valid == len {
                *self = Self::AllValid;
            } else if valid == 0 {
                *self = Self::AllInvalid;
            }
        }
    }

    /// Logical row-wise equality over `len` rows regardless of whether either side was
    /// normalized after mutation.
    pub fn eq_for_len(&self, other: &Self, len: usize) -> bool {
        self.clone().into_normalized(len) == other.clone().into_normalized(len)
    }

    /// Returns a normalized clone of `self`.
    #[inline]
    pub fn into_normalized(mut self, len: usize) -> Self {
        self.normalize(len);
        self
    }

    /// Logical conjunction (`self AND other`) for Strict multi-argument expressions,
    /// automatically collapsing all-1 / all-0 results via [`Self::normalize`].
    pub fn and(&self, other: &Self, len: usize) -> Result<Self, BrewError> {
        self.validate_len(len)?;
        other.validate_len(len)?;

        match (self, other) {
            (Self::AllInvalid, _) | (_, Self::AllInvalid) => {
                Ok(Self::AllInvalid.into_normalized(len))
            }
            (Self::AllValid, rhs) => Ok(rhs.clone().into_normalized(len)),
            (lhs, Self::AllValid) => Ok(lhs.clone().into_normalized(len)),
            (Self::Mask(a), Self::Mask(b)) => {
                let merged = a.and(b)?;
                Ok(Self::Mask(merged).into_normalized(len))
            }
        }
    }

    /// O(1) sub-validity over `[offset .. offset + new_len)` for a parent column of length `total_len`,
    /// automatically normalizing the sliced mask.
    pub fn slice(
        &self,
        offset: usize,
        new_len: usize,
        total_len: usize,
    ) -> Result<Self, BrewError> {
        let end = offset.checked_add(new_len).ok_or_else(|| {
            BrewError::invalid_input(format!(
                "Validity::slice overflow: offset={offset}, len={new_len}"
            ))
        })?;
        if end > total_len {
            return Err(BrewError::invalid_input(format!(
                "Validity::slice out of bounds: range {offset}..{end} exceeds len {total_len}"
            )));
        }
        self.validate_len(total_len)?;

        match self {
            Self::AllValid => Ok(Self::AllValid),
            Self::AllInvalid => Ok(Self::AllInvalid.into_normalized(new_len)),
            Self::Mask(bm) => {
                let sliced = bm.slice(offset, new_len)?;
                Ok(Self::Mask(sliced).into_normalized(new_len))
            }
        }
    }

    /// Returns a compact register-resident `Copy` view [`Live<'_>`] to hoist validity
    /// dispatch outside tight row loops (`docs/zh/design/vector-engine.md` §3.2).
    #[inline]
    pub fn live(&self) -> Live<'_> {
        match self {
            Self::AllValid => Live::AllValid,
            Self::AllInvalid => Live::AllInvalid,
            Self::Mask(bm) => Live::Mask {
                words: bm.words.as_slice(),
                bit_offset: bm.bit_offset,
            },
        }
    }

    /// Returns `true` if backed by a `Pinned` cache block.
    #[inline]
    pub const fn is_pinned(&self) -> bool {
        match self {
            Self::Mask(bm) => bm.is_pinned(),
            _ => false,
        }
    }

    /// Returns a detached copy guaranteed not to hold an [`crate::ErasedBufferPin`].
    #[inline]
    pub fn detach_pin(&self) -> Self {
        match self {
            Self::AllValid => Self::AllValid,
            Self::AllInvalid => Self::AllInvalid,
            Self::Mask(bm) => Self::Mask(bm.detach_pin()),
        }
    }

    /// Detaches from any [`crate::ErasedBufferPin`] in place.
    #[inline]
    pub fn detach_pin_in_place(&mut self) {
        if let Self::Mask(bm) = self {
            bm.detach_pin_in_place();
        }
    }

    /// Exact owned heap capacity bytes.
    #[inline]
    pub fn owned_bytes(&self) -> usize {
        match self {
            Self::Mask(bm) => bm.owned_bytes(),
            _ => 0,
        }
    }

    /// Exact backing shared page bytes.
    #[inline]
    pub fn shared_page_bytes(&self) -> usize {
        match self {
            Self::Mask(bm) => bm.shared_page_bytes(),
            _ => 0,
        }
    }

    /// Exact borrowed pinned slice bytes.
    #[inline]
    pub fn pinned_bytes(&self) -> usize {
        match self {
            Self::Mask(bm) => bm.pinned_bytes(),
            _ => 0,
        }
    }
}

/// Register-resident `Copy` validity view (`docs/zh/design/vector-engine.md` §3.2).
///
/// Designed to be matched once outside hot inner loops so LLVM can vectorize
/// `AllValid` and word-level `Mask` loops without reloading `Validity` discriminants.
#[derive(Debug, Clone, Copy)]
pub enum Live<'l> {
    AllValid,
    AllInvalid,
    /// Word slice and starting bit offset held purely in registers (`Copy` value).
    Mask {
        words: &'l [u64],
        bit_offset: usize,
    },
}

#[cfg(target_pointer_width = "64")]
const _: () = assert!(size_of::<Live<'_>>() <= 32);

impl<'l> Live<'l> {
    /// Checks whether row `index` is valid (caller ensures `index < len`).
    #[inline]
    pub fn is_valid(self, index: usize) -> bool {
        match self {
            Self::AllValid => true,
            Self::AllInvalid => false,
            Self::Mask { words, bit_offset } => {
                let bit_idx = bit_offset + index;
                ((words[bit_idx / 64] >> (bit_idx % 64)) & 1) != 0
            }
        }
    }

    /// Returns an iterator yielding the indices of all valid rows in `0..len`.
    #[inline]
    pub fn iter_valid_indices(self, len: usize) -> LiveValidIter<'l> {
        LiveValidIter::new(self, len)
    }
}

/// Zero-allocation iterator over valid row indices in `0..len` produced by [`Live::iter_valid_indices`].
#[derive(Debug, Clone)]
pub struct LiveValidIter<'l> {
    state: LiveIterState<'l>,
}

#[derive(Debug, Clone)]
enum LiveIterState<'l> {
    Range {
        cur: usize,
        end: usize,
    },
    Empty,
    Mask {
        words: &'l [u64],
        bit_offset: usize,
        len: usize,
        /// Current logical word index (`0..word_count`).
        word_idx: usize,
        word_count: usize,
        /// Remaining set bits in the current aligned 64-bit word.
        current_word: u64,
    },
}

impl<'l> LiveValidIter<'l> {
    fn new(live: Live<'l>, len: usize) -> Self {
        let state = match live {
            Live::AllValid => LiveIterState::Range { cur: 0, end: len },
            Live::AllInvalid => LiveIterState::Empty,
            Live::Mask { words, bit_offset } => {
                if len == 0 {
                    LiveIterState::Empty
                } else {
                    let word_count = Bitmap::word_count(len);
                    let mut first = load_aligned_word(words, bit_offset, 0);
                    if word_count == 1 && !len.is_multiple_of(64) {
                        first &= low_bits_mask(len % 64);
                    }
                    LiveIterState::Mask {
                        words,
                        bit_offset,
                        len,
                        word_idx: 0,
                        word_count,
                        current_word: first,
                    }
                }
            }
        };
        Self { state }
    }
}

impl Iterator for LiveValidIter<'_> {
    type Item = usize;

    #[inline]
    fn next(&mut self) -> Option<Self::Item> {
        match &mut self.state {
            LiveIterState::Range { cur, end } => {
                if *cur < *end {
                    let out = *cur;
                    *cur += 1;
                    Some(out)
                } else {
                    None
                }
            }
            LiveIterState::Empty => None,
            LiveIterState::Mask {
                words,
                bit_offset,
                len,
                word_idx,
                word_count,
                current_word,
            } => loop {
                if *current_word != 0 {
                    let tz = current_word.trailing_zeros() as usize;
                    *current_word &= *current_word - 1;
                    return Some(*word_idx * 64 + tz);
                }
                *word_idx += 1;
                if *word_idx >= *word_count {
                    return None;
                }
                let mut next_word = load_aligned_word(words, *bit_offset, *word_idx);
                if *word_idx + 1 == *word_count && !(*len).is_multiple_of(64) {
                    next_word &= low_bits_mask(*len % 64);
                }
                *current_word = next_word;
            },
        }
    }
}
