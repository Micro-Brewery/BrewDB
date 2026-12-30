//! Dual-representation lazy [`Selection`] (64-row word mask + on-demand `OnceLock<Vec<u32>>`).
//!
//! Aligned with `docs/zh/design/vector-engine.md` §3.3:
//! - Strictly separates `Chunk.selection == None` (unfiltered) from
//!   `Chunk.selection == Some(sel)` with `sel.kept() == 0` (empty selection).
//! - Filter chains and `COUNT(*)` operate on 64-row `u64` words and `kept()` without
//!   ever allocating or materializing `indices: OnceLock<Vec<u32>>`.
//! - First call to [`Selection::as_indices`] extracts sorted `u32` row indices using
//!   `trailing_zeros()` / `w &= w - 1` (`tzcnt`/`blsr`) and caches them for O(1) reuse.

use std::mem::size_of;
use std::sync::OnceLock;

use brew_common::BrewError;

use crate::validity::{Bitmap, low_bits_mask};

/// Dual-representation surviving row selection for a columnar batch (`Chunk`).
#[derive(Debug, Clone)]
pub struct Selection {
    source_rows: usize,
    kept: usize,
    mask: Option<Box<[u64]>>,
    indices: OnceLock<Vec<u32>>,
}

impl Selection {
    /// Constructs a selection from a 64-row word bitmask and precomputed `kept` count.
    ///
    /// Strictly validates:
    /// - `source_rows <= u32::MAX as usize` (so every row index fits in `u32`).
    /// - `mask.len() == Bitmap::word_count(source_rows)`.
    /// - Trailing padding bits beyond `source_rows` in the final word are zero.
    /// - `kept` equals the exact population count of `mask`.
    ///
    /// Does **not** allocate `indices`.
    pub fn from_mask(source_rows: usize, mask: Box<[u64]>, kept: usize) -> Result<Self, BrewError> {
        validate_mask(source_rows, &mask)?;
        let actual_kept: usize = mask.iter().map(|w| w.count_ones() as usize).sum();
        if actual_kept != kept {
            return Err(BrewError::invalid_input(format!(
                "Selection::from_mask kept count mismatch: declared {kept}, actual popcount {actual_kept}"
            )));
        }
        Ok(Self {
            source_rows,
            kept,
            mask: Some(mask),
            indices: OnceLock::new(),
        })
    }

    /// Constructs a selection from a validated 64-row word bitmask, computing `kept` via `POPCNT`.
    ///
    /// Does **not** allocate `indices`.
    pub fn from_mask_auto(source_rows: usize, mask: Box<[u64]>) -> Result<Self, BrewError> {
        validate_mask(source_rows, &mask)?;
        let kept: usize = mask.iter().map(|w| w.count_ones() as usize).sum();
        Ok(Self {
            source_rows,
            kept,
            mask: Some(mask),
            indices: OnceLock::new(),
        })
    }

    /// Constructs a selection from strictly ascending surviving row indices in `0..source_rows`.
    ///
    /// Strictly validates that `source_rows <= u32::MAX as usize`, every index `< source_rows`,
    /// and indices are strictly ascending (no duplicates or out-of-order entries).
    pub fn from_indices(source_rows: usize, indices: Vec<u32>) -> Result<Self, BrewError> {
        if source_rows > u32::MAX as usize {
            return Err(BrewError::invalid_input(format!(
                "Selection source_rows {source_rows} exceeds u32::MAX"
            )));
        }
        let mut prev: Option<u32> = None;
        for &idx in &indices {
            if (idx as usize) >= source_rows {
                return Err(BrewError::invalid_input(format!(
                    "Selection index {idx} out of bounds for source_rows {source_rows}"
                )));
            }
            if let Some(p) = prev
                && idx <= p
            {
                return Err(BrewError::invalid_input(format!(
                    "Selection indices must be strictly ascending: {p} followed by {idx}"
                )));
            }
            prev = Some(idx);
        }
        let kept = indices.len();
        Ok(Self {
            source_rows,
            kept,
            mask: None,
            indices: OnceLock::from(indices),
        })
    }

    /// Creates an empty selection (`kept == 0`) over `source_rows` without heap allocation.
    pub fn empty(source_rows: usize) -> Result<Self, BrewError> {
        if source_rows > u32::MAX as usize {
            return Err(BrewError::invalid_input(format!(
                "Selection source_rows {source_rows} exceeds u32::MAX"
            )));
        }
        Ok(Self {
            source_rows,
            kept: 0,
            mask: None,
            indices: OnceLock::from(Vec::new()),
        })
    }

    /// Creates a mask-backed full selection (`kept == source_rows`) with unmaterialized indices.
    pub fn all(source_rows: usize) -> Result<Self, BrewError> {
        if source_rows > u32::MAX as usize {
            return Err(BrewError::invalid_input(format!(
                "Selection source_rows {source_rows} exceeds u32::MAX"
            )));
        }
        let word_len = Bitmap::word_count(source_rows);
        let mut words = vec![u64::MAX; word_len];
        let rem = source_rows % 64;
        if rem != 0
            && let Some(last) = words.last_mut()
        {
            *last = low_bits_mask(rem);
        }
        Ok(Self {
            source_rows,
            kept: source_rows,
            mask: Some(words.into_boxed_slice()),
            indices: OnceLock::new(),
        })
    }

    /// Original logical row count of the underlying `Chunk`.
    #[inline]
    pub const fn source_rows(&self) -> usize {
        self.source_rows
    }

    /// Exact number of surviving rows (always O(1)).
    #[inline]
    pub const fn kept(&self) -> usize {
        self.kept
    }

    /// Returns `true` when zero rows survive (`kept == 0`).
    #[inline]
    pub const fn is_empty(&self) -> bool {
        self.kept == 0
    }

    /// Returns the 64-row word bitmask if present.
    #[inline]
    pub fn mask_words(&self) -> Option<&[u64]> {
        self.mask.as_deref()
    }

    /// Returns `true` if the compact `u32` index array has been materialized.
    #[inline]
    pub fn has_materialized_indices(&self) -> bool {
        self.indices.get().is_some()
    }

    /// Returns whether row `index` is selected, or `None` if `index >= source_rows`.
    pub fn contains(&self, index: usize) -> Option<bool> {
        if index >= self.source_rows {
            return None;
        }
        if let Some(mask) = &self.mask {
            return Some(((mask[index / 64] >> (index % 64)) & 1) != 0);
        }
        let idx = u32::try_from(index).ok()?;
        Some(self.as_indices().binary_search(&idx).is_ok())
    }

    /// Lazily materializes (once) and returns the compact sorted `u32` surviving row indices.
    ///
    /// Uses `trailing_zeros()` + `w &= w - 1` (`tzcnt`/`blsr`) to extract indices directly
    /// from the 64-bit word mask.
    pub fn as_indices(&self) -> &[u32] {
        self.indices.get_or_init(|| {
            let mut out = Vec::with_capacity(self.kept);
            if let Some(mask) = &self.mask {
                for (word_idx, &word) in mask.iter().enumerate() {
                    let mut w = word;
                    let base = (word_idx * 64) as u32;
                    while w != 0 {
                        let tz = w.trailing_zeros();
                        out.push(base + tz);
                        w &= w - 1;
                    }
                }
            }
            debug_assert_eq!(out.len(), self.kept);
            out
        })
    }

    /// Intersects `self` with another [`Selection`] over the same `source_rows`.
    ///
    /// Preserves the zero-index-allocation mask representation whenever both inputs carry masks.
    pub fn and(&self, other: &Self) -> Result<Self, BrewError> {
        if self.source_rows != other.source_rows {
            return Err(BrewError::invalid_input(format!(
                "Selection::and source_rows mismatch: {} vs {}",
                self.source_rows, other.source_rows
            )));
        }

        if self.is_empty() || other.is_empty() {
            return Self::empty(self.source_rows);
        }

        match (&self.mask, &other.mask) {
            (Some(a), Some(b)) => {
                let mut combined = Vec::with_capacity(a.len());
                let mut kept = 0usize;
                for (&wa, &wb) in a.iter().zip(b.iter()) {
                    let w = wa & wb;
                    kept += w.count_ones() as usize;
                    combined.push(w);
                }
                Ok(Self {
                    source_rows: self.source_rows,
                    kept,
                    mask: Some(combined.into_boxed_slice()),
                    indices: OnceLock::new(),
                })
            }
            (Some(mask), None) => {
                let mut out = Vec::new();
                for &idx in other.as_indices() {
                    let i = idx as usize;
                    if ((mask[i / 64] >> (i % 64)) & 1) != 0 {
                        out.push(idx);
                    }
                }
                Self::from_indices(self.source_rows, out)
            }
            (None, Some(mask)) => {
                let mut out = Vec::new();
                for &idx in self.as_indices() {
                    let i = idx as usize;
                    if ((mask[i / 64] >> (i % 64)) & 1) != 0 {
                        out.push(idx);
                    }
                }
                Self::from_indices(self.source_rows, out)
            }
            (None, None) => {
                let lhs = self.as_indices();
                let rhs = other.as_indices();
                let mut out = Vec::new();
                let (mut i, mut j) = (0usize, 0usize);
                while i < lhs.len() && j < rhs.len() {
                    match lhs[i].cmp(&rhs[j]) {
                        std::cmp::Ordering::Less => i += 1,
                        std::cmp::Ordering::Greater => j += 1,
                        std::cmp::Ordering::Equal => {
                            out.push(lhs[i]);
                            i += 1;
                            j += 1;
                        }
                    }
                }
                Self::from_indices(self.source_rows, out)
            }
        }
    }

    /// Slices the selection to the row window `[offset .. offset + len)`, rebasing surviving
    /// rows to `0..len`.
    pub fn slice(&self, offset: usize, len: usize) -> Result<Self, BrewError> {
        let end = offset.checked_add(len).ok_or_else(|| {
            BrewError::invalid_input(format!(
                "Selection::slice overflow: offset={offset}, len={len}"
            ))
        })?;
        if end > self.source_rows {
            return Err(BrewError::invalid_input(format!(
                "Selection::slice out of bounds: range {offset}..{end} exceeds source_rows {}",
                self.source_rows
            )));
        }

        if len == 0 {
            return Self::empty(0);
        }

        if let Some(mask) = &self.mask {
            let out_words = Bitmap::word_count(len);
            let mut sliced = Vec::with_capacity(out_words);
            let word_skip = offset / 64;
            let shift = offset % 64;
            let rem = len % 64;
            let mut kept = 0usize;

            for w in 0..out_words {
                let src_idx = word_skip + w;
                let mut word = if shift == 0 {
                    mask[src_idx]
                } else {
                    let lo = mask[src_idx] >> shift;
                    let hi = mask.get(src_idx + 1).copied().unwrap_or(0) << (64 - shift);
                    lo | hi
                };
                if w + 1 == out_words && rem != 0 {
                    word &= low_bits_mask(rem);
                }
                kept += word.count_ones() as usize;
                sliced.push(word);
            }

            return Ok(Self {
                source_rows: len,
                kept,
                mask: Some(sliced.into_boxed_slice()),
                indices: OnceLock::new(),
            });
        }

        let start_u32 = offset as u32;
        let end_u32 = end as u32;
        let indices = self.as_indices();
        let lo = indices.partition_point(|&x| x < start_u32);
        let hi = indices.partition_point(|&x| x < end_u32);
        let rebased: Vec<u32> = indices[lo..hi].iter().map(|&x| x - start_u32).collect();
        Self::from_indices(len, rebased)
    }

    /// Exact owned heap bytes currently allocated by this selection (mask + materialized indices).
    #[inline]
    pub fn owned_bytes(&self) -> usize {
        let mask_bytes = self.mask.as_ref().map_or(0, |m| m.len() * size_of::<u64>());
        let idx_bytes = self
            .indices
            .get()
            .map_or(0, |v| v.capacity() * size_of::<u32>());
        mask_bytes + idx_bytes
    }
}

impl PartialEq for Selection {
    fn eq(&self, other: &Self) -> bool {
        if self.source_rows != other.source_rows || self.kept != other.kept {
            return false;
        }
        if self.kept == 0 {
            return true;
        }
        match (&self.mask, &other.mask) {
            (Some(a), Some(b)) => a == b,
            (Some(mask), None) => mask_equals_indices(mask, other.as_indices()),
            (None, Some(mask)) => mask_equals_indices(mask, self.as_indices()),
            (None, None) => self.as_indices() == other.as_indices(),
        }
    }
}

impl Eq for Selection {}

/// Compares a validated 64-row word mask against sorted indices without allocating or
/// materializing `OnceLock<Vec<u32>>`.
fn mask_equals_indices(mask: &[u64], indices: &[u32]) -> bool {
    let mut pos = 0usize;
    for (word_idx, &word) in mask.iter().enumerate() {
        let mut w = word;
        let base = (word_idx * 64) as u32;
        while w != 0 {
            let tz = w.trailing_zeros();
            if indices.get(pos).copied() != Some(base + tz) {
                return false;
            }
            pos += 1;
            w &= w - 1;
        }
    }
    pos == indices.len()
}

fn validate_mask(source_rows: usize, mask: &[u64]) -> Result<(), BrewError> {
    if source_rows > u32::MAX as usize {
        return Err(BrewError::invalid_input(format!(
            "Selection source_rows {source_rows} exceeds u32::MAX"
        )));
    }
    let expected_words = Bitmap::word_count(source_rows);
    if mask.len() != expected_words {
        return Err(BrewError::invalid_input(format!(
            "Selection mask word count {} does not match expected {expected_words} for source_rows {source_rows}",
            mask.len()
        )));
    }
    let rem = source_rows % 64;
    if rem != 0
        && let Some(&last) = mask.last()
        && (last & !low_bits_mask(rem)) != 0
    {
        return Err(BrewError::invalid_input(format!(
            "Selection mask has non-zero trailing padding bits beyond source_rows={source_rows}"
        )));
    }
    Ok(())
}
