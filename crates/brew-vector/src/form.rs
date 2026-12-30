//! Controlled 11-variant `#[non_exhaustive]` [`Form`] enum for compressed and
//! flat columnar execution (`docs/zh/design/vector-engine.md` §4.2).
//!
//! Marking [`Form`] as `#[non_exhaustive]` enforces the L1 architectural guardrail:
//! encoding ownership belongs exclusively to `brew-vector`, and every downstream
//! consumer must provide a `Flat` canonicalization fallback.
//!
//! # Frozen Data-Plane Invariants
//! - **Single-authority `Validity` (`P0-2`)**: Outer `Vector.validity` is the single
//!   authoritative row-level validity for ALL 11 forms. For `Dictionary`, `Gathered`,
//!   and `Rle`, every valid row MUST resolve to a non-NULL entry in `values`/`source`
//!   (NULL rows are represented in outer `Vector.validity`).
//! - **Frozen `BitPacked` bit order (`P1-5`)**: Explicit [`BitPackLayout`] distinguishes
//!   [`BitPackLayout::Linear`] from [`BitPackLayout::FastLanes1024`] so `brew-vortex`
//!   and `brew-expr` share a single unambiguous physical layout contract.

use std::mem::size_of;
use std::sync::Arc;

use brew_common::{BrewError, LogicalType};

use crate::FASTLANES_BLOCK_ROWS;
use crate::buffer::Buffer;
use crate::data::{
    Data, ListOffsets, check_len, slice_list_parts, validate_list_parts, validate_string_views,
    validate_struct_parts,
};
use crate::dict::{DictCodes, DictIdentity};
use crate::scalar::{ScalarValue, validate_decimal128_value};
use crate::string_view::StringView;
use crate::validity::Validity;
use crate::vector::Vector;

/// Immutable FSST symbol table shared via `Arc<FsstSymbolTable>` by [`Form::Fsst`].
///
/// Aligned with `docs/zh/design/vector-engine.md` §4.2:
/// - Up to 255 variable-length symbols (`1..=8` bytes each) packed in 8-byte slots.
/// - Byte code `0xFF` (`ESCAPE_CODE`) escapes a single literal byte that follows immediately.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FsstSymbolTable {
    symbols: Vec<[u8; 8]>,
    lengths: Vec<u8>,
}

impl FsstSymbolTable {
    /// Maximum number of dictionary symbols (`0..255`; code `255` is the escape byte).
    pub const MAX_SYMBOLS: usize = 255;

    /// Byte code indicating that the immediately following byte is a literal byte.
    pub const ESCAPE_CODE: u8 = 0xFF;

    /// Maximum byte length of a single FSST symbol.
    pub const MAX_SYMBOL_LEN: usize = 8;

    /// Creates a validated symbol table from packed 8-byte symbol entries and their lengths.
    pub fn new(symbols: Vec<[u8; 8]>, lengths: Vec<u8>) -> Result<Self, BrewError> {
        if symbols.len() != lengths.len() {
            return Err(BrewError::invalid_input(format!(
                "FsstSymbolTable length mismatch: {} symbols vs {} lengths",
                symbols.len(),
                lengths.len()
            )));
        }
        if symbols.len() > Self::MAX_SYMBOLS {
            return Err(BrewError::invalid_input(format!(
                "FsstSymbolTable supports at most {} symbols, got {}",
                Self::MAX_SYMBOLS,
                symbols.len()
            )));
        }
        for (idx, (&sym, &len)) in symbols.iter().zip(lengths.iter()).enumerate() {
            if len == 0 || (len as usize) > Self::MAX_SYMBOL_LEN {
                return Err(BrewError::invalid_input(format!(
                    "FsstSymbolTable symbol[{idx}] length must be in 1..={}, got {len}",
                    Self::MAX_SYMBOL_LEN
                )));
            }
            if sym[len as usize..].iter().any(|&b| b != 0) {
                return Err(BrewError::invalid_input(format!(
                    "FsstSymbolTable symbol[{idx}] has non-zero padding bytes beyond len {len}"
                )));
            }
        }
        Ok(Self { symbols, lengths })
    }

    /// Constructs a validated symbol table from byte slices (`1..=8` bytes each).
    pub fn from_slices(slices: &[&[u8]]) -> Result<Self, BrewError> {
        if slices.len() > Self::MAX_SYMBOLS {
            return Err(BrewError::invalid_input(format!(
                "FsstSymbolTable supports at most {} symbols, got {}",
                Self::MAX_SYMBOLS,
                slices.len()
            )));
        }
        let mut symbols = Vec::with_capacity(slices.len());
        let mut lengths = Vec::with_capacity(slices.len());
        for (idx, s) in slices.iter().enumerate() {
            if s.is_empty() || s.len() > Self::MAX_SYMBOL_LEN {
                return Err(BrewError::invalid_input(format!(
                    "FsstSymbolTable symbol[{idx}] slice length must be in 1..={}, got {}",
                    Self::MAX_SYMBOL_LEN,
                    s.len()
                )));
            }
            let mut slot = [0u8; 8];
            slot[..s.len()].copy_from_slice(s);
            symbols.push(slot);
            lengths.push(s.len() as u8);
        }
        Ok(Self { symbols, lengths })
    }

    /// Number of symbols in this table (`0..=255`).
    #[inline]
    pub fn len(&self) -> usize {
        self.symbols.len()
    }

    /// Returns `true` if the symbol table contains zero symbols (pure escape-literal encoding).
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.symbols.is_empty()
    }

    /// Looks up the byte slice for symbol `code`, or `None` if `code` is out of bounds or escape.
    #[inline]
    pub fn symbol(&self, code: u8) -> Option<&[u8]> {
        let idx = code as usize;
        let sym = self.symbols.get(idx)?;
        let len = *self.lengths.get(idx)? as usize;
        Some(&sym[..len])
    }

    /// Decodes a single compressed FSST row into `out`.
    pub fn decode_row(&self, compressed: &[u8], out: &mut Vec<u8>) -> Result<(), BrewError> {
        let mut i = 0usize;
        while i < compressed.len() {
            let code = compressed[i];
            i += 1;
            if code == Self::ESCAPE_CODE {
                let Some(&lit) = compressed.get(i) else {
                    return Err(BrewError::corruption(
                        "truncated FSST escape sequence at end of compressed row",
                    ));
                };
                out.push(lit);
                i += 1;
            } else if let Some(sym) = self.symbol(code) {
                out.extend_from_slice(sym);
            } else {
                return Err(BrewError::corruption(format!(
                    "FSST symbol code {code} out of range for table of {} symbol(s)",
                    self.symbols.len()
                )));
            }
        }
        Ok(())
    }

    /// Exact heap capacity bytes owned by this symbol table.
    #[inline]
    pub fn owned_bytes(&self) -> usize {
        self.symbols.capacity() * size_of::<[u8; 8]>() + self.lengths.capacity()
    }
}

/// FastLanes 8-group permutation order (self-inverse involution) for 1024-row blocks.
const FL_ORDER: [usize; 8] = [0, 4, 2, 6, 1, 5, 3, 7];

/// Number of 64-bit SIMD lanes per FastLanes 1024-row block (`1024 / 64 = 16`).
const FL_LANES_U64: usize = 16;

/// Physical bit-order contract for [`Form::BitPacked`] (`P1-5`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum BitPackLayout {
    /// Contiguous LSB-first linear bit packing across `Buffer<u64>`:
    /// logical row `r` occupies bits `[r * bit_width .. (r + 1) * bit_width)`.
    Linear,
    /// FastLanes 1024-row SIMD-transposed 64-bit lane layout:
    /// each 1024-row block occupies `16 * bit_width` `u64` words (16 interleaved lanes ×
    /// 64 transposed steps using `FL_ORDER = [0, 4, 2, 6, 1, 5, 3, 7]`).
    FastLanes1024,
}

/// Typed arithmetic sequence parameter (`i64`, `u64`, or `i128`) for [`Form::Sequence`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum SequenceValue {
    I64(i64),
    U64(u64),
    I128(i128),
}

impl SequenceValue {
    /// Computes `self + index * step` with checked overflow detection.
    pub fn checked_advance(self, index: usize, step: Self) -> Result<Self, BrewError> {
        match (self, step) {
            (Self::I64(base), Self::I64(st)) => {
                let idx = i128::try_from(index)
                    .map_err(|_| BrewError::invalid_input("Sequence index exceeds i128"))?;
                let val = i128::from(base)
                    .checked_add(idx.checked_mul(i128::from(st)).ok_or_else(|| {
                        BrewError::invalid_input("Sequence i64 step * index overflow")
                    })?)
                    .ok_or_else(|| BrewError::invalid_input("Sequence i64 value overflow"))?;
                let narrowed = i64::try_from(val).map_err(|_| {
                    BrewError::invalid_input(format!("Sequence value {val} overflows i64"))
                })?;
                Ok(Self::I64(narrowed))
            }
            (Self::U64(base), Self::U64(st)) => {
                let idx = u128::try_from(index)
                    .map_err(|_| BrewError::invalid_input("Sequence index exceeds u128"))?;
                let val = u128::from(base)
                    .checked_add(idx.checked_mul(u128::from(st)).ok_or_else(|| {
                        BrewError::invalid_input("Sequence u64 step * index overflow")
                    })?)
                    .ok_or_else(|| BrewError::invalid_input("Sequence u64 value overflow"))?;
                let narrowed = u64::try_from(val).map_err(|_| {
                    BrewError::invalid_input(format!("Sequence value {val} overflows u64"))
                })?;
                Ok(Self::U64(narrowed))
            }
            (Self::I128(base), Self::I128(st)) => {
                let idx = i128::try_from(index)
                    .map_err(|_| BrewError::invalid_input("Sequence index exceeds i128"))?;
                let delta = idx.checked_mul(st).ok_or_else(|| {
                    BrewError::invalid_input("Sequence i128 step * index overflow")
                })?;
                let val = base
                    .checked_add(delta)
                    .ok_or_else(|| BrewError::invalid_input("Sequence i128 value overflow"))?;
                Ok(Self::I128(val))
            }
            _ => Err(BrewError::type_error(
                "Sequence base and step must use the same SequenceValue variant",
            )),
        }
    }

    /// Validates that `base` and `step` match `logical_type` and stay in-bounds over `0..len`.
    pub fn validate_sequence(
        logical_type: &LogicalType,
        len: usize,
        base: Self,
        step: Self,
    ) -> Result<(), BrewError> {
        validate_sequence_impl(logical_type, len, base, step)
    }
}

fn validate_sequence_impl(
    logical_type: &LogicalType,
    len: usize,
    base: SequenceValue,
    step: SequenceValue,
) -> Result<(), BrewError> {
    let type_ok = matches!(
        (logical_type, base, step),
        (
            LogicalType::Int8
                | LogicalType::Int16
                | LogicalType::Int32
                | LogicalType::Int64
                | LogicalType::Date32
                | LogicalType::Time64(_)
                | LogicalType::Timestamp { .. },
            SequenceValue::I64(_),
            SequenceValue::I64(_),
        ) | (
            LogicalType::UInt8 | LogicalType::UInt16 | LogicalType::UInt32 | LogicalType::UInt64,
            SequenceValue::U64(_),
            SequenceValue::U64(_),
        ) | (
            LogicalType::Int128 | LogicalType::Decimal128 { .. },
            SequenceValue::I128(_),
            SequenceValue::I128(_),
        )
    );
    if !type_ok {
        return Err(BrewError::type_error(format!(
            "Sequence ({base:?}, {step:?}) is not valid for logical type `{logical_type}`"
        )));
    }

    if len == 0 {
        return Ok(());
    }

    let last = base.checked_advance(len - 1, step)?;
    check_sequence_bounds(logical_type, base)?;
    check_sequence_bounds(logical_type, last)?;
    Ok(())
}

fn check_sequence_bounds(logical_type: &LogicalType, val: SequenceValue) -> Result<(), BrewError> {
    match (logical_type, val) {
        (LogicalType::Int8, SequenceValue::I64(v)) if i8::try_from(v).is_err() => Err(
            BrewError::invalid_input(format!("Sequence value {v} out of Int8 bounds")),
        ),
        (LogicalType::Int16, SequenceValue::I64(v)) if i16::try_from(v).is_err() => Err(
            BrewError::invalid_input(format!("Sequence value {v} out of Int16 bounds")),
        ),
        (LogicalType::Int32 | LogicalType::Date32, SequenceValue::I64(v))
            if i32::try_from(v).is_err() =>
        {
            Err(BrewError::invalid_input(format!(
                "Sequence value {v} out of 32-bit signed bounds"
            )))
        }
        (LogicalType::UInt8, SequenceValue::U64(v)) if u8::try_from(v).is_err() => Err(
            BrewError::invalid_input(format!("Sequence value {v} out of UInt8 bounds")),
        ),
        (LogicalType::UInt16, SequenceValue::U64(v)) if u16::try_from(v).is_err() => Err(
            BrewError::invalid_input(format!("Sequence value {v} out of UInt16 bounds")),
        ),
        (LogicalType::UInt32, SequenceValue::U64(v)) if u32::try_from(v).is_err() => Err(
            BrewError::invalid_input(format!("Sequence value {v} out of UInt32 bounds")),
        ),
        (LogicalType::Decimal128 { precision, .. }, SequenceValue::I128(v)) => {
            validate_decimal128_value(v, *precision)
        }
        _ => Ok(()),
    }
}

/// Discriminant tag for the 11 controlled [`Form`] variants.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(u8)]
pub enum FormKind {
    Flat = 1,
    Constant = 2,
    Sequence = 3,
    Dictionary = 4,
    Gathered = 5,
    BitPacked = 6,
    Rle = 7,
    StringView = 8,
    Fsst = 9,
    List = 10,
    Struct = 11,
}

impl FormKind {
    /// Complete slice of all 11 controlled `FormKind` variants.
    pub const ALL: &'static [Self] = &[
        Self::Flat,
        Self::Constant,
        Self::Sequence,
        Self::Dictionary,
        Self::Gathered,
        Self::BitPacked,
        Self::Rle,
        Self::StringView,
        Self::Fsst,
        Self::List,
        Self::Struct,
    ];
}

/// The 11 controlled physical/compressed vector representations (`docs/zh/design/vector-engine.md` §4.2).
#[derive(Debug, Clone)]
#[non_exhaustive]
pub enum Form {
    /// 1. Contiguous flat physical storage ([`Data`]) for fixed-width primitive/boolean/null types.
    Flat(Data),
    /// 2. Single constant scalar repeated across `len` rows.
    ///
    /// When `len > 0`, `Validity` MUST strictly match the scalar's nullness (`AllInvalid` for
    /// `ScalarValue::Null`, `AllValid` for any non-null scalar).
    Constant(ScalarValue),
    /// 3. Arithmetic progression `base + i * step` (`i64` / `u64` / `i128`).
    Sequence {
        base: SequenceValue,
        step: SequenceValue,
    },
    /// 4. Dictionary-encoded column with explicit [`DictIdentity`] provenance.
    ///
    /// Single-authority `Validity`: every valid row MUST reference a non-NULL entry in `values`.
    Dictionary {
        codes: DictCodes,
        values: Arc<Vector>,
        is_stable: bool,
        identity: DictIdentity,
    },
    /// 5. Lazy row-index indirection over a large source column (`take` / join probe output).
    ///
    /// Defaults `fold_over_source = false`. Single-authority `Validity`: every valid row MUST
    /// reference a non-NULL row in `source`.
    Gathered {
        indices: Buffer<u32>,
        source: Arc<Vector>,
        fold_over_source: bool,
    },
    /// 6. Frame-of-Reference `base` + bit-packed integers under an explicit [`BitPackLayout`].
    BitPacked {
        base: i128,
        bit_width: u8,
        layout: BitPackLayout,
        row_offset: usize,
        packed: Buffer<u64>,
    },
    /// 7. Run-length encoded values with cumulative `run_ends` and optional validated flat cache.
    ///
    /// Single-authority `Validity`: every valid row MUST fall in a run whose `values[run]` is non-NULL.
    Rle {
        values: Box<Vector>,
        run_ends: Buffer<u32>,
        row_offset: usize,
        runs_laid_out: Option<Buffer<u32>>,
    },
    /// 8. Canonical 16-byte `StringView` array + single-arena `Buffer<u8>` (`Utf8`/`Binary`).
    StringView {
        views: Buffer<StringView>,
        arena: Buffer<u8>,
    },
    /// 9. FSST compressed string/binary stream with row-random-access `offsets`.
    Fsst {
        symbols: Arc<FsstSymbolTable>,
        codes: Buffer<u8>,
        offsets: Buffer<u32>,
    },
    /// 10. Variable-length (`LIST`/`MAP`) or fixed-size (`ARRAY`) list with independently compressed child.
    List {
        offsets: Option<ListOffsets>,
        child: Box<Vector>,
        fixed_size: Option<u32>,
    },
    /// 11. Composite struct (`STRUCT`/`UNION`) where each field chooses its own optimal `Form`.
    Struct { fields: Vec<Vector> },
}

impl Form {
    /// Returns the [`FormKind`] discriminant of this form.
    #[inline]
    pub const fn kind(&self) -> FormKind {
        match self {
            Self::Flat(_) => FormKind::Flat,
            Self::Constant(_) => FormKind::Constant,
            Self::Sequence { .. } => FormKind::Sequence,
            Self::Dictionary { .. } => FormKind::Dictionary,
            Self::Gathered { .. } => FormKind::Gathered,
            Self::BitPacked { .. } => FormKind::BitPacked,
            Self::Rle { .. } => FormKind::Rle,
            Self::StringView { .. } => FormKind::StringView,
            Self::Fsst { .. } => FormKind::Fsst,
            Self::List { .. } => FormKind::List,
            Self::Struct { .. } => FormKind::Struct,
        }
    }

    /// Validates all structural, type, bounds, range, and single-authority `Validity` invariants.
    pub fn validate(
        &self,
        logical_type: &LogicalType,
        len: usize,
        validity: &Validity,
    ) -> Result<(), BrewError> {
        match self {
            Self::Flat(data) => data.validate(logical_type, len, validity),
            Self::Constant(scalar) => {
                scalar.validate()?;
                if !scalar.matches_logical_type(logical_type) {
                    return Err(BrewError::type_error(format!(
                        "Form::Constant scalar type `{}` does not match vector logical type `{logical_type}`",
                        scalar.logical_type()
                    )));
                }
                if len > 0 {
                    if scalar.is_null() && !validity.is_all_invalid() {
                        return Err(BrewError::invalid_input(
                            "Form::Constant(Null) with len > 0 must have Validity::AllInvalid",
                        ));
                    }
                    if !scalar.is_null() && !validity.is_all_valid() {
                        return Err(BrewError::invalid_input(
                            "Form::Constant(non-null) with len > 0 must have Validity::AllValid",
                        ));
                    }
                }
                Ok(())
            }
            Self::Sequence { base, step } => {
                validate_sequence_impl(logical_type, len, *base, *step)
            }
            Self::Dictionary {
                codes,
                values,
                identity,
                ..
            } => {
                check_len("Form::Dictionary codes", codes.len(), len)?;
                if values.logical_type() != logical_type {
                    return Err(BrewError::type_error(format!(
                        "Form::Dictionary values logical type `{}` does not match vector logical type `{logical_type}`",
                        values.logical_type()
                    )));
                }
                if let DictIdentity::SharedValuesArc(shared_id) = identity
                    && !shared_id.matches_arc(values)
                {
                    return Err(BrewError::invalid_input(
                        "Form::Dictionary SharedValuesArc handle does not match the live values Arc",
                    ));
                }
                let dict_len = values.len();
                let live = validity.live();
                for idx in live.iter_valid_indices(len) {
                    let code = codes.get(idx).expect("checked codes.len() == len") as usize;
                    if code >= dict_len {
                        return Err(BrewError::invalid_input(format!(
                            "Form::Dictionary code {code} at row {idx} out of bounds for dictionary values len {dict_len}"
                        )));
                    }
                    // P0-2: Single-authority validity — valid rows MUST NOT point to NULL dict entries.
                    if values.is_valid(code) != Some(true) {
                        return Err(BrewError::invalid_input(format!(
                            "Form::Dictionary valid row {idx} references NULL dictionary entry at code {code}; NULLs must be represented in outer Vector.validity"
                        )));
                    }
                }
                Ok(())
            }
            Self::Gathered {
                indices, source, ..
            } => {
                check_len("Form::Gathered indices", indices.len(), len)?;
                if source.logical_type() != logical_type {
                    return Err(BrewError::type_error(format!(
                        "Form::Gathered source logical type `{}` does not match vector logical type `{logical_type}`",
                        source.logical_type()
                    )));
                }
                let source_len = source.len();
                let raw = indices.as_slice();
                let live = validity.live();
                for idx in live.iter_valid_indices(len) {
                    let row_ref = raw[idx] as usize;
                    if row_ref >= source_len {
                        return Err(BrewError::invalid_input(format!(
                            "Form::Gathered index {row_ref} at row {idx} out of bounds for source len {source_len}"
                        )));
                    }
                    // P0-2: Single-authority validity — valid rows MUST NOT point to NULL source rows.
                    if source.is_valid(row_ref) != Some(true) {
                        return Err(BrewError::invalid_input(format!(
                            "Form::Gathered valid row {idx} references NULL source row {row_ref}; NULLs must be represented in outer Vector.validity"
                        )));
                    }
                }
                Ok(())
            }
            Self::BitPacked {
                base,
                bit_width,
                layout,
                row_offset,
                packed,
            } => {
                let (max_bits, min_val, max_val) = bit_packed_type_domain(logical_type)
                    .ok_or_else(|| {
                        BrewError::type_error(format!(
                            "Form::BitPacked does not support logical type `{logical_type}`"
                        ))
                    })?;
                if *bit_width > max_bits {
                    return Err(BrewError::invalid_input(format!(
                        "Form::BitPacked bit_width {bit_width} exceeds max {max_bits} for `{logical_type}`"
                    )));
                }
                // P0-5: Validate `base` and unpacked range `[base, base + max_delta]` against target type domain.
                if *base < min_val || *base > max_val {
                    return Err(BrewError::invalid_input(format!(
                        "Form::BitPacked base {base} out of valid range [{min_val}, {max_val}] for `{logical_type}`"
                    )));
                }
                let max_delta: i128 = if *bit_width == 0 {
                    0
                } else if *bit_width == 64 {
                    i128::from(u64::MAX)
                } else {
                    (1i128 << *bit_width) - 1
                };
                let max_unpacked = base.checked_add(max_delta).ok_or_else(|| {
                    BrewError::invalid_input(format!(
                        "Form::BitPacked base {base} + max_delta {max_delta} overflows i128"
                    ))
                })?;
                if max_unpacked > max_val {
                    return Err(BrewError::invalid_input(format!(
                        "Form::BitPacked unpacked upper bound {max_unpacked} (base={base}, bit_width={bit_width}) exceeds max {max_val} for `{logical_type}`"
                    )));
                }

                let total_rows = row_offset.checked_add(len).ok_or_else(|| {
                    BrewError::invalid_input("Form::BitPacked row_offset + len overflow")
                })?;

                match layout {
                    BitPackLayout::Linear => {
                        let required_bits =
                            total_rows.checked_mul(*bit_width as usize).ok_or_else(|| {
                                BrewError::invalid_input("Form::BitPacked total bit count overflow")
                            })?;
                        let available_bits = packed.len().checked_mul(64).ok_or_else(|| {
                            BrewError::invalid_input(
                                "Form::BitPacked packed buffer bit capacity overflow",
                            )
                        })?;
                        if required_bits > available_bits {
                            return Err(BrewError::invalid_input(format!(
                                "Form::BitPacked(Linear) requires {required_bits} bits (rows={total_rows}, width={bit_width}), but buffer holds {available_bits} bits"
                            )));
                        }
                    }
                    BitPackLayout::FastLanes1024 => {
                        let required_blocks = total_rows.div_ceil(FASTLANES_BLOCK_ROWS);
                        let words_per_block = FL_LANES_U64 * (*bit_width as usize);
                        let required_words = required_blocks
                            .checked_mul(words_per_block)
                            .ok_or_else(|| {
                                BrewError::invalid_input(
                                    "Form::BitPacked(FastLanes1024) word count overflow",
                                )
                            })?;
                        if packed.len() < required_words {
                            return Err(BrewError::invalid_input(format!(
                                "Form::BitPacked(FastLanes1024) requires at least {required_words} u64 words ({required_blocks} block(s) × {words_per_block}), got {}",
                                packed.len()
                            )));
                        }
                    }
                }
                Ok(())
            }
            Self::Rle {
                values,
                run_ends,
                row_offset,
                runs_laid_out,
            } => {
                if values.logical_type() != logical_type {
                    return Err(BrewError::type_error(format!(
                        "Form::Rle values logical type `{}` does not match vector logical type `{logical_type}`",
                        values.logical_type()
                    )));
                }
                if values.len() != run_ends.len() {
                    return Err(BrewError::invalid_input(format!(
                        "Form::Rle values len {} does not match run_ends len {}",
                        values.len(),
                        run_ends.len()
                    )));
                }
                let ends = run_ends.as_slice();
                let mut prev = 0u32;
                for (i, &end) in ends.iter().enumerate() {
                    if end <= prev {
                        return Err(BrewError::invalid_input(format!(
                            "Form::Rle run_ends must be strictly increasing and > 0: run_ends[{i}]={end}, prev={prev}"
                        )));
                    }
                    prev = end;
                }
                let total_covered = ends.last().copied().unwrap_or(0) as usize;
                let required_end = row_offset.checked_add(len).ok_or_else(|| {
                    BrewError::invalid_input("Form::Rle row_offset + len overflow")
                })?;
                if required_end > total_covered {
                    return Err(BrewError::invalid_input(format!(
                        "Form::Rle row range {row_offset}..{required_end} exceeds run_ends total {total_covered}"
                    )));
                }

                // P0-6: Verify `runs_laid_out` exactly matches `run_ends` and `row_offset` (O(len)).
                if let Some(laid_out) = runs_laid_out {
                    check_len("Form::Rle runs_laid_out", laid_out.len(), len)?;
                    if len > 0 {
                        let start_pos = u32::try_from(*row_offset).map_err(|_| {
                            BrewError::invalid_input("Form::Rle row_offset exceeds u32::MAX")
                        })?;
                        let mut run_idx = ends.partition_point(|&e| e <= start_pos);
                        let raw_laid = laid_out.as_slice();
                        for (i, &declared_run) in raw_laid.iter().enumerate() {
                            let abs_row = start_pos + (i as u32);
                            while run_idx < ends.len() && ends[run_idx] <= abs_row {
                                run_idx += 1;
                            }
                            if (declared_run as usize) != run_idx {
                                return Err(BrewError::invalid_input(format!(
                                    "Form::Rle runs_laid_out[{i}]={declared_run} mismatches expected run {run_idx} for row_offset={row_offset}"
                                )));
                            }
                        }
                    }
                }

                // P0-2: Single-authority validity — every valid row must map to a non-NULL run value.
                if len > 0 {
                    match validity {
                        Validity::AllInvalid => {}
                        Validity::AllValid => {
                            let start_pos = u32::try_from(*row_offset).map_err(|_| {
                                BrewError::invalid_input("Form::Rle row_offset exceeds u32::MAX")
                            })?;
                            let end_pos = u32::try_from(required_end).map_err(|_| {
                                BrewError::invalid_input("Form::Rle end row exceeds u32::MAX")
                            })?;
                            let first_run = ends.partition_point(|&e| e <= start_pos);
                            let last_run = ends.partition_point(|&e| e < end_pos);
                            for run_idx in first_run..=last_run.min(ends.len().saturating_sub(1)) {
                                if values.is_valid(run_idx) != Some(true) {
                                    return Err(BrewError::invalid_input(format!(
                                        "Form::Rle AllValid vector references NULL run value at run {run_idx}; NULLs must be represented in outer Vector.validity"
                                    )));
                                }
                            }
                        }
                        Validity::Mask(_) => {
                            let start_pos = u32::try_from(*row_offset).map_err(|_| {
                                BrewError::invalid_input("Form::Rle row_offset exceeds u32::MAX")
                            })?;
                            let mut run_idx = ends.partition_point(|&e| e <= start_pos);
                            for row in validity.live().iter_valid_indices(len) {
                                let abs_row = start_pos + (row as u32);
                                while run_idx < ends.len() && ends[run_idx] <= abs_row {
                                    run_idx += 1;
                                }
                                if values.is_valid(run_idx) != Some(true) {
                                    return Err(BrewError::invalid_input(format!(
                                        "Form::Rle valid row {row} references NULL run value at run {run_idx}; NULLs must be represented in outer Vector.validity"
                                    )));
                                }
                            }
                        }
                    }
                }
                Ok(())
            }
            Self::StringView { views, arena } => {
                if !matches!(logical_type, LogicalType::Utf8 | LogicalType::Binary) {
                    return Err(BrewError::type_error(format!(
                        "Form::StringView requires Utf8 or Binary logical type, got `{logical_type}`"
                    )));
                }
                check_len("Form::StringView views", views.len(), len)?;
                validate_string_views(views.as_slice(), arena.as_slice(), validity, len)
            }
            Self::Fsst { codes, offsets, .. } => {
                if !matches!(logical_type, LogicalType::Utf8 | LogicalType::Binary) {
                    return Err(BrewError::type_error(format!(
                        "Form::Fsst requires Utf8 or Binary logical type, got `{logical_type}`"
                    )));
                }
                let expected_offsets = len
                    .checked_add(1)
                    .ok_or_else(|| BrewError::invalid_input("Form::Fsst offsets len overflow"))?;
                check_len("Form::Fsst offsets", offsets.len(), expected_offsets)?;
                let offs = offsets.as_slice();
                let mut prev = 0u32;
                for (i, &cur) in offs.iter().enumerate() {
                    if i > 0 && cur < prev {
                        return Err(BrewError::invalid_input(format!(
                            "Form::Fsst offsets must be non-decreasing: offsets[{prev_idx}]={prev} > offsets[{i}]={cur}",
                            prev_idx = i - 1
                        )));
                    }
                    if (cur as usize) > codes.len() {
                        return Err(BrewError::invalid_input(format!(
                            "Form::Fsst offsets[{i}]={cur} exceeds compressed codes len {}",
                            codes.len()
                        )));
                    }
                    prev = cur;
                }
                Ok(())
            }
            Self::List {
                offsets,
                child,
                fixed_size,
            } => {
                let LogicalType::List(elem_ty) = logical_type else {
                    return Err(BrewError::type_error(format!(
                        "Form::List requires LogicalType::List, got `{logical_type}`"
                    )));
                };
                validate_list_parts(elem_ty, len, offsets.as_ref(), child, *fixed_size)
            }
            Self::Struct { fields } => {
                let LogicalType::Struct(struct_fields) = logical_type else {
                    return Err(BrewError::type_error(format!(
                        "Form::Struct requires LogicalType::Struct, got `{logical_type}`"
                    )));
                };
                validate_struct_parts(struct_fields, len, fields, validity)
            }
        }
    }

    /// Slices the form over `[offset .. offset + new_len)`
    /// (O(1) zero-copy when underlying buffers are `Shared`/`Pinned`; `O(new_len)` copy when `Owned`).
    pub fn slice(
        &self,
        offset: usize,
        new_len: usize,
        total_len: usize,
    ) -> Result<Self, BrewError> {
        let end = offset.checked_add(new_len).ok_or_else(|| {
            BrewError::invalid_input(format!(
                "Form::slice overflow: offset={offset}, len={new_len}"
            ))
        })?;
        if end > total_len {
            return Err(BrewError::invalid_input(format!(
                "Form::slice out of bounds: range {offset}..{end} exceeds len {total_len}"
            )));
        }

        match self {
            Self::Flat(data) => Ok(Self::Flat(data.slice(offset, new_len, total_len)?)),
            Self::Constant(scalar) => Ok(Self::Constant(scalar.clone())),
            Self::Sequence { base, step } => {
                let new_base = if new_len == 0 {
                    *base
                } else {
                    base.checked_advance(offset, *step)?
                };
                Ok(Self::Sequence {
                    base: new_base,
                    step: *step,
                })
            }
            Self::Dictionary {
                codes,
                values,
                is_stable,
                identity,
            } => Ok(Self::Dictionary {
                codes: codes.slice(offset, new_len)?,
                values: Arc::clone(values),
                is_stable: *is_stable,
                identity: identity.clone(),
            }),
            Self::Gathered {
                indices,
                source,
                fold_over_source,
            } => Ok(Self::Gathered {
                indices: indices.slice(offset, new_len)?,
                source: Arc::clone(source),
                fold_over_source: *fold_over_source,
            }),
            Self::BitPacked {
                base,
                bit_width,
                layout,
                row_offset,
                packed,
            } => Ok(Self::BitPacked {
                base: *base,
                bit_width: *bit_width,
                layout: *layout,
                row_offset: row_offset + offset,
                packed: packed.clone(),
            }),
            Self::Rle {
                values,
                run_ends,
                row_offset,
                runs_laid_out,
            } => {
                let sliced_laid_out = match runs_laid_out {
                    Some(buf) => Some(buf.slice(offset, new_len)?),
                    None => None,
                };
                Ok(Self::Rle {
                    values: values.clone(),
                    run_ends: run_ends.clone(),
                    row_offset: row_offset + offset,
                    runs_laid_out: sliced_laid_out,
                })
            }
            Self::StringView { views, arena } => Ok(Self::StringView {
                views: views.slice(offset, new_len)?,
                arena: if new_len == 0 {
                    Buffer::empty()
                } else {
                    arena.clone()
                },
            }),
            Self::Fsst {
                symbols,
                codes,
                offsets,
            } => Ok(Self::Fsst {
                symbols: Arc::clone(symbols),
                codes: if new_len == 0 {
                    Buffer::empty()
                } else {
                    codes.clone()
                },
                offsets: if new_len == 0 {
                    Buffer::from_vec(vec![0u32])
                } else {
                    offsets.slice(offset, new_len + 1)?
                },
            }),
            Self::List {
                offsets,
                child,
                fixed_size,
            } => {
                let (new_offsets, new_child) =
                    slice_list_parts(offsets.as_ref(), child, *fixed_size, offset, new_len)?;
                Ok(Self::List {
                    offsets: new_offsets,
                    child: Box::new(new_child),
                    fixed_size: *fixed_size,
                })
            }
            Self::Struct { fields } => {
                let mut sliced = Vec::with_capacity(fields.len());
                for field in fields {
                    sliced.push(field.slice(offset, new_len)?);
                }
                Ok(Self::Struct { fields: sliced })
            }
        }
    }

    /// Returns `true` if any buffer inside this form borrows a `Pinned` cache block.
    pub fn is_pinned(&self) -> bool {
        match self {
            Self::Flat(data) => data.is_pinned(),
            Self::Constant(_) | Self::Sequence { .. } => false,
            Self::Dictionary { codes, values, .. } => codes.is_pinned() || values.is_pinned(),
            Self::Gathered {
                indices, source, ..
            } => indices.is_pinned() || source.is_pinned(),
            Self::BitPacked { packed, .. } => packed.is_pinned(),
            Self::Rle {
                values,
                run_ends,
                runs_laid_out,
                ..
            } => {
                values.is_pinned()
                    || run_ends.is_pinned()
                    || runs_laid_out.as_ref().is_some_and(Buffer::is_pinned)
            }
            Self::StringView { views, arena } => views.is_pinned() || arena.is_pinned(),
            Self::Fsst { codes, offsets, .. } => codes.is_pinned() || offsets.is_pinned(),
            Self::List { offsets, child, .. } => {
                offsets.as_ref().is_some_and(ListOffsets::is_pinned) || child.is_pinned()
            }
            Self::Struct { fields } => fields.iter().any(Vector::is_pinned),
        }
    }

    /// Returns a detached copy guaranteed to hold zero [`crate::ErasedBufferPin`] references.
    pub fn detach_pin(&self) -> Self {
        match self {
            Self::Flat(data) => Self::Flat(data.detach_pin()),
            Self::Constant(s) => Self::Constant(s.clone()),
            Self::Sequence { base, step } => Self::Sequence {
                base: *base,
                step: *step,
            },
            Self::Dictionary {
                codes,
                values,
                is_stable,
                identity,
            } => {
                let (new_values, new_identity) = if values.is_pinned() {
                    let detached_arc = Arc::new(values.detach_pin());
                    let updated_id = match identity {
                        DictIdentity::SharedValuesArc(_) => {
                            DictIdentity::from_shared_values(&detached_arc)
                        }
                        other => other.clone(),
                    };
                    (detached_arc, updated_id)
                } else {
                    (Arc::clone(values), identity.clone())
                };
                Self::Dictionary {
                    codes: codes.detach_pin(),
                    values: new_values,
                    is_stable: *is_stable,
                    identity: new_identity,
                }
            }
            Self::Gathered {
                indices,
                source,
                fold_over_source,
            } => {
                let new_source = if source.is_pinned() {
                    Arc::new(source.detach_pin())
                } else {
                    Arc::clone(source)
                };
                Self::Gathered {
                    indices: indices.detach_pin(),
                    source: new_source,
                    fold_over_source: *fold_over_source,
                }
            }
            Self::BitPacked {
                base,
                bit_width,
                layout,
                row_offset,
                packed,
            } => Self::BitPacked {
                base: *base,
                bit_width: *bit_width,
                layout: *layout,
                row_offset: *row_offset,
                packed: packed.detach_pin(),
            },
            Self::Rle {
                values,
                run_ends,
                row_offset,
                runs_laid_out,
            } => Self::Rle {
                values: Box::new(values.detach_pin()),
                run_ends: run_ends.detach_pin(),
                row_offset: *row_offset,
                runs_laid_out: runs_laid_out.as_ref().map(Buffer::detach_pin),
            },
            Self::StringView { views, arena } => Self::StringView {
                views: views.detach_pin(),
                arena: arena.detach_pin(),
            },
            Self::Fsst {
                symbols,
                codes,
                offsets,
            } => Self::Fsst {
                symbols: Arc::clone(symbols),
                codes: codes.detach_pin(),
                offsets: offsets.detach_pin(),
            },
            Self::List {
                offsets,
                child,
                fixed_size,
            } => Self::List {
                offsets: offsets.as_ref().map(ListOffsets::detach_pin),
                child: Box::new(child.detach_pin()),
                fixed_size: *fixed_size,
            },
            Self::Struct { fields } => Self::Struct {
                fields: fields.iter().map(Vector::detach_pin).collect(),
            },
        }
    }

    /// Detaches all `Pinned` buffers in place.
    pub fn detach_pin_in_place(&mut self) {
        match self {
            Self::Flat(data) => data.detach_pin_in_place(),
            Self::Constant(_) | Self::Sequence { .. } => {}
            Self::Dictionary {
                codes,
                values,
                identity,
                ..
            } => {
                codes.detach_pin_in_place();
                if values.is_pinned() {
                    let detached = Arc::new(values.detach_pin());
                    if matches!(identity, DictIdentity::SharedValuesArc(_)) {
                        *identity = DictIdentity::from_shared_values(&detached);
                    }
                    *values = detached;
                }
            }
            Self::Gathered {
                indices, source, ..
            } => {
                indices.detach_pin_in_place();
                if source.is_pinned() {
                    *source = Arc::new(source.detach_pin());
                }
            }
            Self::BitPacked { packed, .. } => packed.detach_pin_in_place(),
            Self::Rle {
                values,
                run_ends,
                runs_laid_out,
                ..
            } => {
                values.detach_pin_in_place();
                run_ends.detach_pin_in_place();
                if let Some(buf) = runs_laid_out {
                    buf.detach_pin_in_place();
                }
            }
            Self::StringView { views, arena } => {
                views.detach_pin_in_place();
                arena.detach_pin_in_place();
            }
            Self::Fsst { codes, offsets, .. } => {
                codes.detach_pin_in_place();
                offsets.detach_pin_in_place();
            }
            Self::List { offsets, child, .. } => {
                if let Some(offs) = offsets {
                    offs.detach_pin_in_place();
                }
                child.detach_pin_in_place();
            }
            Self::Struct { fields } => {
                for field in fields {
                    field.detach_pin_in_place();
                }
            }
        }
    }

    /// Exact owned heap capacity bytes across buffers directly owned by this form.
    pub fn owned_bytes(&self) -> usize {
        match self {
            Self::Flat(data) => data.owned_bytes(),
            Self::Constant(scalar) => scalar.owned_bytes(),
            Self::Sequence { .. } => 0,
            Self::Dictionary { codes, .. } => codes.owned_bytes(),
            Self::Gathered { indices, .. } => indices.owned_bytes(),
            Self::BitPacked { packed, .. } => packed.owned_bytes(),
            Self::Rle {
                values,
                run_ends,
                runs_laid_out,
                ..
            } => {
                values.owned_bytes()
                    + run_ends.owned_bytes()
                    + runs_laid_out.as_ref().map_or(0, Buffer::owned_bytes)
            }
            Self::StringView { views, arena } => views.owned_bytes() + arena.owned_bytes(),
            Self::Fsst { codes, offsets, .. } => codes.owned_bytes() + offsets.owned_bytes(),
            Self::List { offsets, child, .. } => {
                offsets.as_ref().map_or(0, ListOffsets::owned_bytes) + child.owned_bytes()
            }
            Self::Struct { fields } => fields.iter().map(Vector::owned_bytes).sum(),
        }
    }

    /// Exact backing shared page bytes across buffers in this form.
    pub fn shared_page_bytes(&self) -> usize {
        match self {
            Self::Flat(data) => data.shared_page_bytes(),
            Self::Constant(_) | Self::Sequence { .. } => 0,
            Self::Dictionary { codes, values, .. } => {
                codes.shared_page_bytes() + values.owned_bytes() + values.shared_page_bytes()
            }
            Self::Gathered {
                indices, source, ..
            } => indices.shared_page_bytes() + source.owned_bytes() + source.shared_page_bytes(),
            Self::BitPacked { packed, .. } => packed.shared_page_bytes(),
            Self::Rle {
                values,
                run_ends,
                runs_laid_out,
                ..
            } => {
                values.shared_page_bytes()
                    + run_ends.shared_page_bytes()
                    + runs_laid_out.as_ref().map_or(0, Buffer::shared_page_bytes)
            }
            Self::StringView { views, arena } => {
                views.shared_page_bytes() + arena.shared_page_bytes()
            }
            Self::Fsst {
                symbols,
                codes,
                offsets,
            } => symbols.owned_bytes() + codes.shared_page_bytes() + offsets.shared_page_bytes(),
            Self::List { offsets, child, .. } => {
                offsets.as_ref().map_or(0, ListOffsets::shared_page_bytes)
                    + child.shared_page_bytes()
            }
            Self::Struct { fields } => fields.iter().map(Vector::shared_page_bytes).sum(),
        }
    }

    /// Exact borrowed pinned slice bytes across all buffers in this form.
    pub fn pinned_bytes(&self) -> usize {
        match self {
            Self::Flat(data) => data.pinned_bytes(),
            Self::Constant(_) | Self::Sequence { .. } => 0,
            Self::Dictionary { codes, values, .. } => codes.pinned_bytes() + values.pinned_bytes(),
            Self::Gathered {
                indices, source, ..
            } => indices.pinned_bytes() + source.pinned_bytes(),
            Self::BitPacked { packed, .. } => packed.pinned_bytes(),
            Self::Rle {
                values,
                run_ends,
                runs_laid_out,
                ..
            } => {
                values.pinned_bytes()
                    + run_ends.pinned_bytes()
                    + runs_laid_out.as_ref().map_or(0, Buffer::pinned_bytes)
            }
            Self::StringView { views, arena } => views.pinned_bytes() + arena.pinned_bytes(),
            Self::Fsst { codes, offsets, .. } => codes.pinned_bytes() + offsets.pinned_bytes(),
            Self::List { offsets, child, .. } => {
                offsets.as_ref().map_or(0, ListOffsets::pinned_bytes) + child.pinned_bytes()
            }
            Self::Struct { fields } => fields.iter().map(Vector::pinned_bytes).sum(),
        }
    }
}

/// Locates the RLE run index for logical `row` in `O(log R)` via binary search over `run_ends`.
#[inline]
pub fn rle_run_index_for_row(run_ends: &[u32], row_offset: usize, row: usize) -> Option<usize> {
    let target = u32::try_from(row_offset.checked_add(row)?).ok()?;
    let run_idx = run_ends.partition_point(|&end| end <= target);
    if run_idx < run_ends.len() {
        Some(run_idx)
    } else {
        None
    }
}

/// Maps a logical index `0..1024` inside a FastLanes 1024-row 64-bit block to `(lane, step)`.
#[inline]
pub const fn fastlanes_u64_lane_and_step(logical_in_block: usize) -> (usize, usize) {
    let lane = logical_in_block % FL_LANES_U64;
    let within = (logical_in_block / FL_LANES_U64) % 8;
    let group = logical_in_block / 128;
    let step = 8 * FL_ORDER[group] + within;
    (lane, step)
}

/// Packs up to 1024 unsigned deltas (`< 1 << bit_width`) into a FastLanes 1024-row block
/// (`16 * bit_width` `u64` words), matching [`unpack_bit_packed_row`] under [`BitPackLayout::FastLanes1024`].
pub fn pack_fastlanes_1024_block(deltas: &[u64], bit_width: u8) -> Result<Vec<u64>, BrewError> {
    if deltas.len() > FASTLANES_BLOCK_ROWS {
        return Err(BrewError::invalid_input(format!(
            "FastLanes1024 block accepts at most {FASTLANES_BLOCK_ROWS} values, got {}",
            deltas.len()
        )));
    }
    if bit_width > 64 {
        return Err(BrewError::invalid_input(format!(
            "bit_width must be in 0..=64, got {bit_width}"
        )));
    }
    let bw = bit_width as usize;
    let mut words = vec![0u64; FL_LANES_U64 * bw];
    if bw == 0 {
        return Ok(words);
    }
    let mask = if bit_width == 64 {
        u64::MAX
    } else {
        (1u64 << bit_width) - 1
    };
    for (logical, &raw_delta) in deltas.iter().enumerate() {
        let delta = raw_delta & mask;
        let (lane, step) = fastlanes_u64_lane_and_step(logical);
        let bit_pos = step * bw;
        let w = bit_pos / 64;
        let shift = bit_pos % 64;
        words[w * FL_LANES_U64 + lane] |= delta << shift;
        if shift + bw > 64 {
            words[(w + 1) * FL_LANES_U64 + lane] |= delta >> (64 - shift);
        }
    }
    Ok(words)
}

/// Unpacks a single Frame-of-Reference bit-packed integer at logical `row` according to `layout`.
#[inline]
pub fn unpack_bit_packed_row(
    base: i128,
    bit_width: u8,
    layout: BitPackLayout,
    row_offset: usize,
    packed: &[u64],
    row: usize,
) -> Option<i128> {
    if bit_width == 0 {
        return Some(base);
    }
    if bit_width > 64 {
        return None;
    }
    let bw = bit_width as usize;
    let mask = if bit_width == 64 {
        u64::MAX
    } else {
        (1u64 << bit_width) - 1
    };
    let abs_row = row_offset.checked_add(row)?;

    let raw = match layout {
        BitPackLayout::Linear => {
            let bit_pos = abs_row.checked_mul(bw)?;
            let word_idx = bit_pos / 64;
            let bit_in_word = bit_pos % 64;
            let lo = *packed.get(word_idx)?;
            if bit_in_word + bw <= 64 {
                (lo >> bit_in_word) & mask
            } else {
                let hi = *packed.get(word_idx + 1)?;
                ((lo >> bit_in_word) | (hi << (64 - bit_in_word))) & mask
            }
        }
        BitPackLayout::FastLanes1024 => {
            let block_idx = abs_row / FASTLANES_BLOCK_ROWS;
            let in_block = abs_row % FASTLANES_BLOCK_ROWS;
            let block_base = block_idx.checked_mul(FL_LANES_U64 * bw)?;
            let (lane, step) = fastlanes_u64_lane_and_step(in_block);
            let bit_pos = step * bw;
            let w = bit_pos / 64;
            let shift = bit_pos % 64;
            let lo = *packed.get(block_base + w * FL_LANES_U64 + lane)?;
            if shift + bw <= 64 {
                (lo >> shift) & mask
            } else {
                let hi = *packed.get(block_base + (w + 1) * FL_LANES_U64 + lane)?;
                ((lo >> shift) | (hi << (64 - shift))) & mask
            }
        }
    };
    base.checked_add(i128::from(raw))
}

/// Returns `(max_bit_width, min_i128, max_i128)` for supported `Form::BitPacked` logical types.
fn bit_packed_type_domain(logical_type: &LogicalType) -> Option<(u8, i128, i128)> {
    match logical_type {
        LogicalType::Int8 => Some((8, i128::from(i8::MIN), i128::from(i8::MAX))),
        LogicalType::Int16 => Some((16, i128::from(i16::MIN), i128::from(i16::MAX))),
        LogicalType::Int32 | LogicalType::Date32 => {
            Some((32, i128::from(i32::MIN), i128::from(i32::MAX)))
        }
        LogicalType::Int64 | LogicalType::Time64(_) | LogicalType::Timestamp { .. } => {
            Some((64, i128::from(i64::MIN), i128::from(i64::MAX)))
        }
        LogicalType::UInt8 => Some((8, 0, i128::from(u8::MAX))),
        LogicalType::UInt16 => Some((16, 0, i128::from(u16::MAX))),
        LogicalType::UInt32 => Some((32, 0, i128::from(u32::MAX))),
        LogicalType::UInt64 => Some((64, 0, i128::from(u64::MAX))),
        LogicalType::Int128 => Some((64, i128::MIN, i128::MAX)),
        LogicalType::Decimal128 { precision, .. } => {
            let max_abs = (10u128.pow(u32::from(*precision)) - 1) as i128;
            Some((64, -max_abs, max_abs))
        }
        _ => None,
    }
}
