//! Physical flat storage representation [`Data`] decoupled from SQL [`LogicalType`].
//!
//! Aligned with `docs/zh/design/vector-engine.md` §4.3 and `P1-3` single canonical form:
//! - [`Data`] covers flat primitive / fixed-width physical arrays (`Null`, `Bool`, integers,
//!   floats, structured [`Interval`], and `FixedSizeBinary`).
//! - Variable-length and nested columns have a **single canonical representation** on
//!   [`crate::Form`]: `Form::StringView` (`Utf8` / `Binary`), `Form::List`, and `Form::Struct`.
//!   There is zero duplicate representation between `Data` and `Form`.

use brew_common::{BrewError, LogicalType, StructField};

use crate::buffer::Buffer;
use crate::scalar::Interval;
use crate::string_view::StringView;
use crate::validity::{Bitmap, Validity};
use crate::vector::Vector;

/// Offset array for variable-length `List` columns (`Buffer<u32>` or `Buffer<u64>`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ListOffsets {
    UInt32(Buffer<u32>),
    UInt64(Buffer<u64>),
}

impl ListOffsets {
    /// Number of offset entries (`row_count + 1` for a valid prefix-offset list).
    #[inline]
    pub fn len(&self) -> usize {
        match self {
            Self::UInt32(b) => b.len(),
            Self::UInt64(b) => b.len(),
        }
    }

    /// Returns `true` if empty.
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Returns the `usize` offset at `index`, or `None` if out of bounds or overflowing `usize`.
    #[inline]
    pub fn get(&self, index: usize) -> Option<usize> {
        match self {
            Self::UInt32(b) => b
                .as_slice()
                .get(index)
                .copied()
                .and_then(|v| usize::try_from(v).ok()),
            Self::UInt64(b) => b
                .as_slice()
                .get(index)
                .copied()
                .and_then(|v| usize::try_from(v).ok()),
        }
    }

    /// Validates prefix offsets for a list column of `row_count` rows backed by `child_len` elements.
    pub fn validate_for_list(&self, row_count: usize, child_len: usize) -> Result<(), BrewError> {
        let expected_len = row_count
            .checked_add(1)
            .ok_or_else(|| BrewError::invalid_input("ListOffsets length overflow"))?;
        if self.len() != expected_len {
            return Err(BrewError::invalid_input(format!(
                "ListOffsets length {} does not match row_count + 1 ({expected_len})",
                self.len()
            )));
        }

        let mut prev = 0usize;
        for i in 0..expected_len {
            let cur = self.get(i).ok_or_else(|| {
                BrewError::invalid_input(format!("ListOffsets[{i}] exceeds platform usize::MAX"))
            })?;
            if i > 0 && cur < prev {
                return Err(BrewError::invalid_input(format!(
                    "ListOffsets must be monotonically non-decreasing: offset[{prev_idx}]={prev} > offset[{i}]={cur}",
                    prev_idx = i - 1
                )));
            }
            if cur > child_len {
                return Err(BrewError::invalid_input(format!(
                    "ListOffsets[{i}]={cur} exceeds child vector length {child_len}"
                )));
            }
            prev = cur;
        }
        Ok(())
    }

    /// Slices offsets for a sliced list of `[offset .. offset + row_len)`
    /// (O(1) zero-copy when `Shared`/`Pinned`; `O(row_len)` copy when `Owned`).
    pub fn slice_for_rows(&self, offset: usize, row_len: usize) -> Result<Self, BrewError> {
        let slice_len = row_len
            .checked_add(1)
            .ok_or_else(|| BrewError::invalid_input("ListOffsets slice length overflow"))?;
        match self {
            Self::UInt32(b) => Ok(Self::UInt32(b.slice(offset, slice_len)?)),
            Self::UInt64(b) => Ok(Self::UInt64(b.slice(offset, slice_len)?)),
        }
    }

    #[inline]
    pub const fn is_pinned(&self) -> bool {
        match self {
            Self::UInt32(b) => b.is_pinned(),
            Self::UInt64(b) => b.is_pinned(),
        }
    }

    #[inline]
    pub fn detach_pin(&self) -> Self {
        match self {
            Self::UInt32(b) => Self::UInt32(b.detach_pin()),
            Self::UInt64(b) => Self::UInt64(b.detach_pin()),
        }
    }

    #[inline]
    pub fn detach_pin_in_place(&mut self) {
        match self {
            Self::UInt32(b) => b.detach_pin_in_place(),
            Self::UInt64(b) => b.detach_pin_in_place(),
        }
    }

    #[inline]
    pub fn owned_bytes(&self) -> usize {
        match self {
            Self::UInt32(b) => b.owned_bytes(),
            Self::UInt64(b) => b.owned_bytes(),
        }
    }

    #[inline]
    pub fn shared_page_bytes(&self) -> usize {
        match self {
            Self::UInt32(b) => b.shared_page_bytes(),
            Self::UInt64(b) => b.shared_page_bytes(),
        }
    }

    #[inline]
    pub fn pinned_bytes(&self) -> usize {
        match self {
            Self::UInt32(b) => b.pinned_bytes(),
            Self::UInt64(b) => b.pinned_bytes(),
        }
    }
}

/// Flat physical storage payload used exclusively by [`crate::Form::Flat`].
///
/// Variable-length strings/binary (`Utf8`/`Binary`) use [`crate::Form::StringView`];
/// nested lists and structs use [`crate::Form::List`] and [`crate::Form::Struct`].
#[derive(Debug, Clone)]
pub enum Data {
    /// Zero-byte physical storage for [`LogicalType::Null`], storing only the logical row count.
    Null(usize),
    /// Bit-packed boolean values (`LogicalType::Bool`).
    Bool(Bitmap),
    Int8(Buffer<i8>),
    Int16(Buffer<i16>),
    /// Shared physical backing for `Int32` and `Date32`.
    Int32(Buffer<i32>),
    /// Shared physical backing for `Int64`, `Time64`, and `Timestamp`.
    Int64(Buffer<i64>),
    /// Shared physical backing for `Int128`, `Decimal128`, and `Uuid`.
    Int128(Buffer<i128>),
    UInt8(Buffer<u8>),
    UInt16(Buffer<u16>),
    UInt32(Buffer<u32>),
    UInt64(Buffer<u64>),
    Float32(Buffer<f32>),
    Float64(Buffer<f64>),
    /// Structured 16-byte calendar + duration intervals (`LogicalType::Interval`).
    Interval(Buffer<Interval>),
    /// Contiguous fixed-width binary values (`bytes.len() == len * width`).
    FixedSizeBinary {
        width: u32,
        bytes: Buffer<u8>,
    },
}

impl Data {
    /// Number of logical rows represented by this physical payload.
    pub fn len(&self) -> usize {
        match self {
            Self::Null(n) => *n,
            Self::Bool(bm) => bm.len(),
            Self::Int8(b) => b.len(),
            Self::Int16(b) => b.len(),
            Self::Int32(b) => b.len(),
            Self::Int64(b) => b.len(),
            Self::Int128(b) => b.len(),
            Self::UInt8(b) => b.len(),
            Self::UInt16(b) => b.len(),
            Self::UInt32(b) => b.len(),
            Self::UInt64(b) => b.len(),
            Self::Float32(b) => b.len(),
            Self::Float64(b) => b.len(),
            Self::Interval(b) => b.len(),
            Self::FixedSizeBinary { width, bytes } => {
                bytes.len().checked_div(*width as usize).unwrap_or(0)
            }
        }
    }

    /// Returns `true` if `len() == 0`.
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Validates that this physical `Data` matches `logical_type`, `expected_len`, and `validity`.
    pub fn validate(
        &self,
        logical_type: &LogicalType,
        expected_len: usize,
        validity: &Validity,
    ) -> Result<(), BrewError> {
        match (logical_type, self) {
            (LogicalType::Null, Self::Null(n)) => {
                if *n != expected_len {
                    return Err(BrewError::invalid_input(format!(
                        "Data::Null len {n} does not match expected len {expected_len}"
                    )));
                }
                if expected_len > 0 && !validity.is_all_invalid() {
                    return Err(BrewError::invalid_input(
                        "LogicalType::Null vector with len > 0 must have Validity::AllInvalid",
                    ));
                }
                Ok(())
            }
            (LogicalType::Bool, Self::Bool(bm)) => check_len("Data::Bool", bm.len(), expected_len),
            (LogicalType::Int8, Self::Int8(b)) => check_len("Data::Int8", b.len(), expected_len),
            (LogicalType::Int16, Self::Int16(b)) => check_len("Data::Int16", b.len(), expected_len),
            (LogicalType::Int32 | LogicalType::Date32, Self::Int32(b)) => {
                check_len("Data::Int32", b.len(), expected_len)
            }
            (
                LogicalType::Int64 | LogicalType::Time64(_) | LogicalType::Timestamp { .. },
                Self::Int64(b),
            ) => check_len("Data::Int64", b.len(), expected_len),
            (
                LogicalType::Int128 | LogicalType::Decimal128 { .. } | LogicalType::Uuid,
                Self::Int128(b),
            ) => check_len("Data::Int128", b.len(), expected_len),
            (LogicalType::UInt8, Self::UInt8(b)) => check_len("Data::UInt8", b.len(), expected_len),
            (LogicalType::UInt16, Self::UInt16(b)) => {
                check_len("Data::UInt16", b.len(), expected_len)
            }
            (LogicalType::UInt32, Self::UInt32(b)) => {
                check_len("Data::UInt32", b.len(), expected_len)
            }
            (LogicalType::UInt64, Self::UInt64(b)) => {
                check_len("Data::UInt64", b.len(), expected_len)
            }
            (LogicalType::Float32, Self::Float32(b)) => {
                check_len("Data::Float32", b.len(), expected_len)
            }
            (LogicalType::Float64, Self::Float64(b)) => {
                check_len("Data::Float64", b.len(), expected_len)
            }
            (LogicalType::Interval, Self::Interval(b)) => {
                check_len("Data::Interval", b.len(), expected_len)
            }
            (LogicalType::FixedSizeBinary(expected_w), Self::FixedSizeBinary { width, bytes }) => {
                if *width != *expected_w {
                    return Err(BrewError::type_error(format!(
                        "Data::FixedSizeBinary width {width} does not match LogicalType::FixedSizeBinary({expected_w})"
                    )));
                }
                let expected_bytes =
                    expected_len.checked_mul(*width as usize).ok_or_else(|| {
                        BrewError::invalid_input("Data::FixedSizeBinary byte length overflow")
                    })?;
                if bytes.len() != expected_bytes {
                    return Err(BrewError::invalid_input(format!(
                        "Data::FixedSizeBinary byte len {} does not match expected {expected_bytes} (len={expected_len}, width={width})",
                        bytes.len()
                    )));
                }
                Ok(())
            }
            (LogicalType::Utf8 | LogicalType::Binary, _) => Err(BrewError::type_error(format!(
                "`{logical_type}` must use Form::StringView (or compressed string form), not Form::Flat"
            ))),
            (LogicalType::List(_), _) => Err(BrewError::type_error(format!(
                "`{logical_type}` must use Form::List (or Constant/Gathered), not Form::Flat"
            ))),
            (LogicalType::Struct(_), _) => Err(BrewError::type_error(format!(
                "`{logical_type}` must use Form::Struct (or Constant/Gathered), not Form::Flat"
            ))),
            _ => Err(BrewError::type_error(format!(
                "physical Data layout does not match logical type `{logical_type}`"
            ))),
        }
    }

    /// Slices physical storage over `[offset .. offset + new_len)`
    /// (O(1) zero-copy when underlying buffers are `Shared`/`Pinned`; `O(new_len)` copy when `Owned`).
    pub fn slice(
        &self,
        offset: usize,
        new_len: usize,
        total_len: usize,
    ) -> Result<Self, BrewError> {
        let end = offset.checked_add(new_len).ok_or_else(|| {
            BrewError::invalid_input(format!(
                "Data::slice overflow: offset={offset}, len={new_len}"
            ))
        })?;
        if end > total_len {
            return Err(BrewError::invalid_input(format!(
                "Data::slice out of bounds: range {offset}..{end} exceeds len {total_len}"
            )));
        }

        match self {
            Self::Null(_) => Ok(Self::Null(new_len)),
            Self::Bool(bm) => Ok(Self::Bool(bm.slice(offset, new_len)?)),
            Self::Int8(b) => Ok(Self::Int8(b.slice(offset, new_len)?)),
            Self::Int16(b) => Ok(Self::Int16(b.slice(offset, new_len)?)),
            Self::Int32(b) => Ok(Self::Int32(b.slice(offset, new_len)?)),
            Self::Int64(b) => Ok(Self::Int64(b.slice(offset, new_len)?)),
            Self::Int128(b) => Ok(Self::Int128(b.slice(offset, new_len)?)),
            Self::UInt8(b) => Ok(Self::UInt8(b.slice(offset, new_len)?)),
            Self::UInt16(b) => Ok(Self::UInt16(b.slice(offset, new_len)?)),
            Self::UInt32(b) => Ok(Self::UInt32(b.slice(offset, new_len)?)),
            Self::UInt64(b) => Ok(Self::UInt64(b.slice(offset, new_len)?)),
            Self::Float32(b) => Ok(Self::Float32(b.slice(offset, new_len)?)),
            Self::Float64(b) => Ok(Self::Float64(b.slice(offset, new_len)?)),
            Self::Interval(b) => Ok(Self::Interval(b.slice(offset, new_len)?)),
            Self::FixedSizeBinary { width, bytes } => {
                let w = *width as usize;
                let byte_off = offset.checked_mul(w).ok_or_else(|| {
                    BrewError::invalid_input("Data::FixedSizeBinary slice offset overflow")
                })?;
                let byte_len = new_len.checked_mul(w).ok_or_else(|| {
                    BrewError::invalid_input("Data::FixedSizeBinary slice len overflow")
                })?;
                Ok(Self::FixedSizeBinary {
                    width: *width,
                    bytes: bytes.slice(byte_off, byte_len)?,
                })
            }
        }
    }

    /// Returns `true` if any underlying buffer holds a `Pinned` cache block.
    pub fn is_pinned(&self) -> bool {
        match self {
            Self::Null(_) => false,
            Self::Bool(bm) => bm.is_pinned(),
            Self::Int8(b) => b.is_pinned(),
            Self::Int16(b) => b.is_pinned(),
            Self::Int32(b) => b.is_pinned(),
            Self::Int64(b) => b.is_pinned(),
            Self::Int128(b) => b.is_pinned(),
            Self::UInt8(b) => b.is_pinned(),
            Self::UInt16(b) => b.is_pinned(),
            Self::UInt32(b) => b.is_pinned(),
            Self::UInt64(b) => b.is_pinned(),
            Self::Float32(b) => b.is_pinned(),
            Self::Float64(b) => b.is_pinned(),
            Self::Interval(b) => b.is_pinned(),
            Self::FixedSizeBinary { bytes, .. } => bytes.is_pinned(),
        }
    }

    /// Returns a detached copy with zero [`crate::ErasedBufferPin`] references.
    pub fn detach_pin(&self) -> Self {
        match self {
            Self::Null(n) => Self::Null(*n),
            Self::Bool(bm) => Self::Bool(bm.detach_pin()),
            Self::Int8(b) => Self::Int8(b.detach_pin()),
            Self::Int16(b) => Self::Int16(b.detach_pin()),
            Self::Int32(b) => Self::Int32(b.detach_pin()),
            Self::Int64(b) => Self::Int64(b.detach_pin()),
            Self::Int128(b) => Self::Int128(b.detach_pin()),
            Self::UInt8(b) => Self::UInt8(b.detach_pin()),
            Self::UInt16(b) => Self::UInt16(b.detach_pin()),
            Self::UInt32(b) => Self::UInt32(b.detach_pin()),
            Self::UInt64(b) => Self::UInt64(b.detach_pin()),
            Self::Float32(b) => Self::Float32(b.detach_pin()),
            Self::Float64(b) => Self::Float64(b.detach_pin()),
            Self::Interval(b) => Self::Interval(b.detach_pin()),
            Self::FixedSizeBinary { width, bytes } => Self::FixedSizeBinary {
                width: *width,
                bytes: bytes.detach_pin(),
            },
        }
    }

    /// Detaches all `Pinned` buffers in place.
    pub fn detach_pin_in_place(&mut self) {
        match self {
            Self::Null(_) => {}
            Self::Bool(bm) => bm.detach_pin_in_place(),
            Self::Int8(b) => b.detach_pin_in_place(),
            Self::Int16(b) => b.detach_pin_in_place(),
            Self::Int32(b) => b.detach_pin_in_place(),
            Self::Int64(b) => b.detach_pin_in_place(),
            Self::Int128(b) => b.detach_pin_in_place(),
            Self::UInt8(b) => b.detach_pin_in_place(),
            Self::UInt16(b) => b.detach_pin_in_place(),
            Self::UInt32(b) => b.detach_pin_in_place(),
            Self::UInt64(b) => b.detach_pin_in_place(),
            Self::Float32(b) => b.detach_pin_in_place(),
            Self::Float64(b) => b.detach_pin_in_place(),
            Self::Interval(b) => b.detach_pin_in_place(),
            Self::FixedSizeBinary { bytes, .. } => bytes.detach_pin_in_place(),
        }
    }

    /// Exact owned heap capacity bytes across all backing buffers.
    pub fn owned_bytes(&self) -> usize {
        match self {
            Self::Null(_) => 0,
            Self::Bool(bm) => bm.owned_bytes(),
            Self::Int8(b) => b.owned_bytes(),
            Self::Int16(b) => b.owned_bytes(),
            Self::Int32(b) => b.owned_bytes(),
            Self::Int64(b) => b.owned_bytes(),
            Self::Int128(b) => b.owned_bytes(),
            Self::UInt8(b) => b.owned_bytes(),
            Self::UInt16(b) => b.owned_bytes(),
            Self::UInt32(b) => b.owned_bytes(),
            Self::UInt64(b) => b.owned_bytes(),
            Self::Float32(b) => b.owned_bytes(),
            Self::Float64(b) => b.owned_bytes(),
            Self::Interval(b) => b.owned_bytes(),
            Self::FixedSizeBinary { bytes, .. } => bytes.owned_bytes(),
        }
    }

    /// Exact backing shared page bytes across all backing buffers.
    pub fn shared_page_bytes(&self) -> usize {
        match self {
            Self::Null(_) => 0,
            Self::Bool(bm) => bm.shared_page_bytes(),
            Self::Int8(b) => b.shared_page_bytes(),
            Self::Int16(b) => b.shared_page_bytes(),
            Self::Int32(b) => b.shared_page_bytes(),
            Self::Int64(b) => b.shared_page_bytes(),
            Self::Int128(b) => b.shared_page_bytes(),
            Self::UInt8(b) => b.shared_page_bytes(),
            Self::UInt16(b) => b.shared_page_bytes(),
            Self::UInt32(b) => b.shared_page_bytes(),
            Self::UInt64(b) => b.shared_page_bytes(),
            Self::Float32(b) => b.shared_page_bytes(),
            Self::Float64(b) => b.shared_page_bytes(),
            Self::Interval(b) => b.shared_page_bytes(),
            Self::FixedSizeBinary { bytes, .. } => bytes.shared_page_bytes(),
        }
    }

    /// Exact borrowed pinned slice bytes across all backing buffers.
    pub fn pinned_bytes(&self) -> usize {
        match self {
            Self::Null(_) => 0,
            Self::Bool(bm) => bm.pinned_bytes(),
            Self::Int8(b) => b.pinned_bytes(),
            Self::Int16(b) => b.pinned_bytes(),
            Self::Int32(b) => b.pinned_bytes(),
            Self::Int64(b) => b.pinned_bytes(),
            Self::Int128(b) => b.pinned_bytes(),
            Self::UInt8(b) => b.pinned_bytes(),
            Self::UInt16(b) => b.pinned_bytes(),
            Self::UInt32(b) => b.pinned_bytes(),
            Self::UInt64(b) => b.pinned_bytes(),
            Self::Float32(b) => b.pinned_bytes(),
            Self::Float64(b) => b.pinned_bytes(),
            Self::Interval(b) => b.pinned_bytes(),
            Self::FixedSizeBinary { bytes, .. } => bytes.pinned_bytes(),
        }
    }
}

pub(crate) fn check_len(kind: &str, actual: usize, expected: usize) -> Result<(), BrewError> {
    if actual != expected {
        return Err(BrewError::invalid_input(format!(
            "{kind} length {actual} does not match expected vector length {expected}"
        )));
    }
    Ok(())
}

pub(crate) fn validate_string_views(
    views: &[StringView],
    arena: &[u8],
    validity: &Validity,
    len: usize,
) -> Result<(), BrewError> {
    let live = validity.live();
    for idx in live.iter_valid_indices(len) {
        views[idx].validate_against_arena(arena)?;
    }
    Ok(())
}

pub(crate) fn validate_list_parts(
    elem_ty: &LogicalType,
    len: usize,
    offsets: Option<&ListOffsets>,
    child: &Vector,
    fixed_size: Option<u32>,
) -> Result<(), BrewError> {
    if child.logical_type() != elem_ty {
        return Err(BrewError::type_error(format!(
            "List child logical type `{}` does not match declared element type `{elem_ty}`",
            child.logical_type()
        )));
    }
    match (offsets, fixed_size) {
        (Some(offs), None) => offs.validate_for_list(len, child.len()),
        (None, Some(n)) => {
            if n == 0 {
                return Err(BrewError::invalid_input(
                    "fixed-size List must have fixed_size > 0",
                ));
            }
            let expected_child_len = len
                .checked_mul(n as usize)
                .ok_or_else(|| BrewError::invalid_input("fixed-size List child length overflow"))?;
            if child.len() != expected_child_len {
                return Err(BrewError::invalid_input(format!(
                    "fixed-size List child len {} does not match len * fixed_size ({expected_child_len})",
                    child.len()
                )));
            }
            Ok(())
        }
        (Some(_), Some(_)) => Err(BrewError::invalid_input(
            "List cannot specify both variable offsets and fixed_size",
        )),
        (None, None) => Err(BrewError::invalid_input(
            "List must specify either offsets or fixed_size",
        )),
    }
}

pub(crate) fn slice_list_parts(
    offsets: Option<&ListOffsets>,
    child: &Vector,
    fixed_size: Option<u32>,
    offset: usize,
    new_len: usize,
) -> Result<(Option<ListOffsets>, Vector), BrewError> {
    match (offsets, fixed_size) {
        (Some(offs), None) => {
            let new_offs = offs.slice_for_rows(offset, new_len)?;
            Ok((Some(new_offs), child.clone()))
        }
        (None, Some(n)) => {
            let n_usize = n as usize;
            let child_off = offset
                .checked_mul(n_usize)
                .ok_or_else(|| BrewError::invalid_input("fixed-size List slice offset overflow"))?;
            let child_len = new_len
                .checked_mul(n_usize)
                .ok_or_else(|| BrewError::invalid_input("fixed-size List slice length overflow"))?;
            Ok((None, child.slice(child_off, child_len)?))
        }
        _ => Err(BrewError::invalid_input(
            "invalid List invariants during slice",
        )),
    }
}

pub(crate) fn validate_struct_parts(
    struct_fields: &[StructField],
    len: usize,
    fields: &[Vector],
    parent_validity: &Validity,
) -> Result<(), BrewError> {
    if fields.len() != struct_fields.len() {
        return Err(BrewError::invalid_input(format!(
            "Struct has {} child vector(s) but logical type declares {} field(s)",
            fields.len(),
            struct_fields.len()
        )));
    }
    for (child, sf) in fields.iter().zip(struct_fields.iter()) {
        if child.len() != len {
            return Err(BrewError::invalid_input(format!(
                "Struct field `{}` len {} does not match struct vector len {len}",
                sf.name,
                child.len()
            )));
        }
        if child.logical_type() != &sf.data_type {
            return Err(BrewError::type_error(format!(
                "Struct field `{}` logical type `{}` does not match declared `{}`",
                sf.name,
                child.logical_type(),
                sf.data_type
            )));
        }
        if !sf.nullable && len > 0 {
            match parent_validity {
                Validity::AllInvalid => {}
                Validity::AllValid => {
                    if child.null_count() > 0 {
                        return Err(BrewError::constraint_violation(format!(
                            "Struct non-nullable field `{}` contains {} NULL value(s)",
                            sf.name,
                            child.null_count()
                        )));
                    }
                }
                Validity::Mask(_) => {
                    for row in parent_validity.live().iter_valid_indices(len) {
                        if child.is_valid(row) == Some(false) {
                            return Err(BrewError::constraint_violation(format!(
                                "Struct non-nullable field `{}` is NULL at valid parent row {row}",
                                sf.name
                            )));
                        }
                    }
                }
            }
        }
    }
    Ok(())
}
