//! Columnar [`Vector`] combining [`LogicalType`], row count, [`Validity`], and [`Form`].
//!
//! Aligned with `docs/zh/design/vector-engine.md` §4.2–4.3 and `docs/zh/design/query-engine.md` §4.4.

use std::sync::Arc;

use brew_common::{BrewError, LogicalType};

use crate::buffer::Buffer;
use crate::constants::MAX_VECTOR_CHUNK_SIZE;
use crate::data::{Data, ListOffsets};
use crate::dict::{DictCodes, DictIdentity};
use crate::form::{BitPackLayout, Form, FormKind, SequenceValue};
use crate::fsst::FsstSymbolTable;
use crate::scalar::ScalarValue;
use crate::string_view::StringView;
use crate::validity::{Live, Validity};

/// Columnar vector encapsulating logical SQL type, row length, single-authority NULL
/// validity, and physical [`Form`].
///
/// Always `'static + Send + Sync`.
#[derive(Debug, Clone)]
pub struct Vector {
    logical_type: LogicalType,
    len: usize,
    validity: Validity,
    form: Form,
}

impl Vector {
    /// Constructs a validated batch-level [`Vector`], enforcing `len <= MAX_VECTOR_CHUNK_SIZE`
    /// (`65_536`, supporting any configured `vector.chunk_size`), valid [`LogicalType`],
    /// matching [`Validity`], and form-specific physical invariants.
    ///
    /// Operators enforcing a smaller runtime-configured `vector.chunk_size` (e.g., `8192`)
    /// may call [`Self::new_with_max_len`].
    pub fn new(
        logical_type: LogicalType,
        len: usize,
        validity: Validity,
        form: Form,
    ) -> Result<Self, BrewError> {
        Self::new_with_max_len(logical_type, len, validity, form, MAX_VECTOR_CHUNK_SIZE)
    }

    /// Constructs a validated [`Vector`] with an explicit upper row bound `max_len`.
    pub fn new_with_max_len(
        logical_type: LogicalType,
        len: usize,
        validity: Validity,
        form: Form,
        max_len: usize,
    ) -> Result<Self, BrewError> {
        if len > max_len {
            return Err(BrewError::invalid_input(format!(
                "Vector len {len} exceeds maximum allowed batch size {max_len}"
            )));
        }
        Self::new_unbounded(logical_type, len, validity, form)
    }

    /// Constructs a validated [`Vector`] without the [`MAX_VECTOR_CHUNK_SIZE`] cap.
    ///
    /// Intended for `List` child vectors, `Dictionary` value tables, and `Gathered` source
    /// blocks whose row count may legitimately exceed a single execution chunk.
    pub fn new_unbounded(
        logical_type: LogicalType,
        len: usize,
        mut validity: Validity,
        form: Form,
    ) -> Result<Self, BrewError> {
        logical_type.validate()?;
        validity.validate_len(len)?;
        validity.normalize(len);
        form.validate(&logical_type, len, &validity)?;
        Ok(Self {
            logical_type,
            len,
            validity,
            form,
        })
    }

    /// Constructs a batch-level `Form::Flat` vector (for fixed-width primitive/bool/null types).
    pub fn from_flat(
        logical_type: LogicalType,
        validity: Validity,
        data: Data,
    ) -> Result<Self, BrewError> {
        let len = data.len();
        Self::new(logical_type, len, validity, Form::Flat(data))
    }

    /// Constructs an unbounded `Form::Flat` vector (for `List` children, `Dictionary` values, or `Gathered` sources).
    pub fn from_flat_unbounded(
        logical_type: LogicalType,
        validity: Validity,
        data: Data,
    ) -> Result<Self, BrewError> {
        let len = data.len();
        Self::new_unbounded(logical_type, len, validity, Form::Flat(data))
    }

    /// Constructs a `Form::Constant` vector of length `len`.
    pub fn new_constant(scalar: ScalarValue, len: usize) -> Result<Self, BrewError> {
        let logical_type = scalar.logical_type();
        let validity = if scalar.is_null() && len > 0 {
            Validity::AllInvalid
        } else {
            Validity::AllValid
        };
        Self::new(logical_type, len, validity, Form::Constant(scalar))
    }

    /// Constructs a `Form::Sequence` vector of length `len`.
    pub fn new_sequence(
        logical_type: LogicalType,
        len: usize,
        validity: Validity,
        base: SequenceValue,
        step: SequenceValue,
    ) -> Result<Self, BrewError> {
        Self::new(logical_type, len, validity, Form::Sequence { base, step })
    }

    /// Constructs a `Form::Dictionary` vector with explicit [`DictIdentity`].
    pub fn new_dictionary(
        codes: DictCodes,
        values: Arc<Vector>,
        validity: Validity,
        is_stable: bool,
        identity: DictIdentity,
    ) -> Result<Self, BrewError> {
        let logical_type = values.logical_type().clone();
        let len = codes.len();
        Self::new(
            logical_type,
            len,
            validity,
            Form::Dictionary {
                codes,
                values,
                is_stable,
                identity,
            },
        )
    }

    /// Constructs a `Form::Gathered` vector with `fold_over_source = false` (safe default).
    pub fn new_gathered(
        indices: Buffer<u32>,
        source: Arc<Vector>,
        validity: Validity,
    ) -> Result<Self, BrewError> {
        Self::new_gathered_with_fold(indices, source, validity, false)
    }

    /// Constructs a `Form::Gathered` vector with explicit `fold_over_source` flag.
    pub fn new_gathered_with_fold(
        indices: Buffer<u32>,
        source: Arc<Vector>,
        validity: Validity,
        fold_over_source: bool,
    ) -> Result<Self, BrewError> {
        let logical_type = source.logical_type().clone();
        let len = indices.len();
        Self::new(
            logical_type,
            len,
            validity,
            Form::Gathered {
                indices,
                source,
                fold_over_source,
            },
        )
    }

    /// Constructs a `Form::BitPacked` vector with explicit [`BitPackLayout`].
    pub fn new_bit_packed(
        logical_type: LogicalType,
        len: usize,
        validity: Validity,
        base: i128,
        bit_width: u8,
        layout: BitPackLayout,
        packed: Buffer<u64>,
    ) -> Result<Self, BrewError> {
        Self::new(
            logical_type,
            len,
            validity,
            Form::BitPacked {
                base,
                bit_width,
                layout,
                row_offset: 0,
                packed,
            },
        )
    }

    /// Constructs a `Form::Rle` vector from run values and cumulative `run_ends`.
    pub fn new_rle(
        values: Vector,
        run_ends: Buffer<u32>,
        validity: Validity,
    ) -> Result<Self, BrewError> {
        let logical_type = values.logical_type().clone();
        let len = run_ends.as_slice().last().copied().unwrap_or(0) as usize;
        Self::new(
            logical_type,
            len,
            validity,
            Form::Rle {
                values: Box::new(values),
                run_ends,
                row_offset: 0,
                runs_laid_out: None,
            },
        )
    }

    /// Constructs a canonical `Form::StringView` vector for `Utf8` or `Binary`.
    ///
    /// Validates arena bounds, inline zero-padding, and outlined 4-byte prefix consistency
    /// for all valid rows.
    ///
    /// **UTF-8 validation policy (`P2-5`)**: Construction does **not** scan every string byte
    /// for UTF-8 validity; ingestion/file-reader boundaries validate UTF-8 on input, and
    /// [`StringView::as_str`] validates UTF-8 on checked access. Downstream kernels MUST NOT
    /// call `str::from_utf8_unchecked` unless backed by a trusted validated producer.
    pub fn new_string_view(
        logical_type: LogicalType,
        views: Buffer<StringView>,
        arena: Buffer<u8>,
        validity: Validity,
    ) -> Result<Self, BrewError> {
        let len = views.len();
        Self::new(
            logical_type,
            len,
            validity,
            Form::StringView { views, arena },
        )
    }

    /// Constructs a `Form::Fsst` vector for `Utf8` or `Binary`.
    pub fn new_fsst(
        logical_type: LogicalType,
        symbols: Arc<FsstSymbolTable>,
        codes: Buffer<u8>,
        offsets: Buffer<u32>,
        validity: Validity,
    ) -> Result<Self, BrewError> {
        let len = offsets.len().checked_sub(1).ok_or_else(|| {
            BrewError::invalid_input("Form::Fsst offsets must contain at least 1 entry")
        })?;
        Self::new(
            logical_type,
            len,
            validity,
            Form::Fsst {
                symbols,
                codes,
                offsets,
            },
        )
    }

    /// Constructs a variable-length `Form::List` vector.
    pub fn new_list(
        logical_type: LogicalType,
        offsets: ListOffsets,
        child: Vector,
        validity: Validity,
    ) -> Result<Self, BrewError> {
        let len = offsets.len().checked_sub(1).ok_or_else(|| {
            BrewError::invalid_input("Form::List offsets must contain at least 1 entry")
        })?;
        Self::new(
            logical_type,
            len,
            validity,
            Form::List {
                offsets: Some(offsets),
                child: Box::new(child),
                fixed_size: None,
            },
        )
    }

    /// Constructs a fixed-size `Form::List` (`ARRAY`) vector.
    pub fn new_fixed_size_list(
        logical_type: LogicalType,
        fixed_size: u32,
        child: Vector,
        validity: Validity,
    ) -> Result<Self, BrewError> {
        if fixed_size == 0 {
            return Err(BrewError::invalid_input(
                "fixed-size List must have fixed_size > 0",
            ));
        }
        let n = fixed_size as usize;
        if !child.len().is_multiple_of(n) {
            return Err(BrewError::invalid_input(format!(
                "fixed-size List child len {} is not a multiple of fixed_size {fixed_size}",
                child.len()
            )));
        }
        let len = child.len() / n;
        Self::new(
            logical_type,
            len,
            validity,
            Form::List {
                offsets: None,
                child: Box::new(child),
                fixed_size: Some(fixed_size),
            },
        )
    }

    /// Constructs a `Form::Struct` vector with independently compressed field vectors.
    pub fn new_struct(
        logical_type: LogicalType,
        len: usize,
        fields: Vec<Vector>,
        validity: Validity,
    ) -> Result<Self, BrewError> {
        Self::new(logical_type, len, validity, Form::Struct { fields })
    }

    /// Canonical SQL logical type of this vector.
    #[inline]
    pub const fn logical_type(&self) -> &LogicalType {
        &self.logical_type
    }

    /// Logical row count of this vector.
    #[inline]
    pub const fn len(&self) -> usize {
        self.len
    }

    /// Returns `true` when `len() == 0`.
    #[inline]
    pub const fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// Single-authority three-state NULL validity.
    #[inline]
    pub const fn validity(&self) -> &Validity {
        &self.validity
    }

    /// Register-resident `Copy` validity view for hot loops.
    #[inline]
    pub fn live(&self) -> Live<'_> {
        self.validity.live()
    }

    /// Physical / compressed form of this vector.
    #[inline]
    pub const fn form(&self) -> &Form {
        &self.form
    }

    /// Discriminant tag of this vector's [`Form`].
    #[inline]
    pub const fn form_kind(&self) -> FormKind {
        self.form.kind()
    }

    /// Exact number of valid (non-NULL) rows (authoritative across all 11 forms).
    #[inline]
    pub fn valid_count(&self) -> usize {
        self.validity.valid_count(self.len)
    }

    /// Exact number of NULL rows (authoritative across all 11 forms).
    #[inline]
    pub fn null_count(&self) -> usize {
        self.validity.null_count(self.len)
    }

    /// Returns whether row `index` is valid (`true`) or NULL (`false`), or `None` if out of bounds.
    #[inline]
    pub fn is_valid(&self, index: usize) -> Option<bool> {
        self.validity.is_valid(index, self.len)
    }

    /// Slices this vector over `[offset .. offset + new_len)`.
    ///
    /// Slicing is O(1) zero-copy for `Shared` and `Pinned` buffers; `Owned` buffers copy
    /// unless frozen first via [`Buffer::into_page`]. Zero-length slices release pinned/shared handles.
    pub fn slice(&self, offset: usize, new_len: usize) -> Result<Self, BrewError> {
        let new_validity = self.validity.slice(offset, new_len, self.len)?;
        let new_form = self.form.slice(offset, new_len, self.len)?;
        Ok(Self {
            logical_type: self.logical_type.clone(),
            len: new_len,
            validity: new_validity,
            form: new_form,
        })
    }

    /// Returns the [`DictIdentity`] if this vector is in [`Form::Dictionary`], or `None` otherwise
    /// (e.g., Mem-tier `Flat`/`StringView` or other non-dictionary forms).
    #[inline]
    pub const fn dict_identity(&self) -> Option<&DictIdentity> {
        match &self.form {
            Form::Dictionary { identity, .. } => Some(identity),
            _ => None,
        }
    }

    /// Checks whether `self` and `other` are BOTH dictionary-encoded AND safe to merge directly
    /// by integer code (`docs/zh/design/query-engine.md` §4.4).
    #[inline]
    pub fn is_dict_code_space_compatible_with(&self, other: &Self) -> bool {
        match (&self.form, &other.form) {
            (
                Form::Dictionary {
                    is_stable: s1,
                    identity: id1,
                    ..
                },
                Form::Dictionary {
                    is_stable: s2,
                    identity: id2,
                    ..
                },
            ) => id1.can_merge_codes(id2, *s1, *s2),
            _ => false,
        }
    }

    /// Returns `true` if any underlying buffer holds a `Pinned` cache block.
    #[inline]
    pub fn is_pinned(&self) -> bool {
        self.validity.is_pinned() || self.form.is_pinned()
    }

    /// Returns a detached copy guaranteed not to hold any [`crate::ErasedBufferPin`].
    pub fn detach_pin(&self) -> Self {
        Self {
            logical_type: self.logical_type.clone(),
            len: self.len,
            validity: self.validity.detach_pin(),
            form: self.form.detach_pin(),
        }
    }

    /// Detaches all `Pinned` cache-block references in place.
    pub fn detach_pin_in_place(&mut self) {
        self.validity.detach_pin_in_place();
        self.form.detach_pin_in_place();
    }

    /// Exact owned heap capacity bytes across `validity` and `form`.
    #[inline]
    pub fn owned_bytes(&self) -> usize {
        self.validity.owned_bytes() + self.form.owned_bytes()
    }

    /// Exact backing shared page bytes across `validity` and `form`.
    #[inline]
    pub fn shared_page_bytes(&self) -> usize {
        self.validity.shared_page_bytes() + self.form.shared_page_bytes()
    }

    /// Exact borrowed pinned slice bytes across `validity` and `form`.
    #[inline]
    pub fn pinned_bytes(&self) -> usize {
        self.validity.pinned_bytes() + self.form.pinned_bytes()
    }
}
