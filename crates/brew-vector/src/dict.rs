//! Dictionary code-space identity contract ([`DictIdentity`]), ABA-immune
//! [`SharedDictValuesId`], and compact code buffers ([`DictCodes`]).
//!
//! Strictly aligned with `docs/zh/design/query-engine.md` §4.4:
//! - Single-file / RowGroup Vortex `Dict` and single-file `SHARED_DICT` / `SHARED_TABLE`
//!   code spaces are **never** globally stable across files, even when `is_stable == true`.
//! - Direct cross-batch / cross-file grouping, hashing, or joining by integer code is
//!   permitted **only** when BOTH:
//!   1. [`DictIdentity::is_code_space_compatible`] returns `true` (same live in-process
//!      immutable `Arc<Vector>` proven via [`SharedDictValuesId`], OR same Cellar
//!      `(table_id, column_id, dict_generation)` append-only `global_dictionary_v1`); AND
//!   2. Both dictionary instances satisfy code stability (`is_stable == true`) and operator
//!      SQL equality semantics.
//! - Mixed Mem-tier / Head-Log inline `Flat`/`StringView` batches or heterogeneous local
//!   dictionaries must fail compatibility checks and fall back to value decoding or
//!   operator-private unified re-encoding.

use std::fmt;
use std::ptr;
use std::sync::{Arc, Weak};

use brew_common::{BrewError, ColumnId, TableId};

use crate::buffer::Buffer;
use crate::vector::Vector;

/// Unforgeable, ABA-immune weak identity handle for an in-process shared dictionary
/// `Arc<Vector>` (`P1-2`).
///
/// Holding a `Weak<Vector>` ensures:
/// 1. Safe Rust code cannot forge an identity from a raw `usize` pointer address.
/// 2. As long as any handle exists, the allocator cannot reuse the `ArcInner` address,
///    and once all strong `Arc<Vector>` owners drop (`strong_count() == 0`), compatibility
///    checks deterministically return `false` — eliminating heap-address ABA hazards.
///
/// ```compile_fail
/// use brew_vector::SharedDictValuesId;
/// // Private inner field prevents forging a SharedDictValuesId from a raw address.
/// let _ = SharedDictValuesId { weak: std::sync::Weak::new() };
/// ```
#[derive(Clone)]
pub struct SharedDictValuesId {
    weak: Weak<Vector>,
}

impl SharedDictValuesId {
    /// Captures a live weak identity bound to `values`.
    #[inline]
    pub fn new(values: &Arc<Vector>) -> Self {
        Self {
            weak: Arc::downgrade(values),
        }
    }

    /// Returns `true` if at least one strong `Arc<Vector>` referencing the dictionary values
    /// is still alive.
    #[inline]
    pub fn is_live(&self) -> bool {
        self.weak.strong_count() > 0
    }

    /// Returns `true` iff this handle is live and points to the exact same `Arc<Vector>` allocation.
    #[inline]
    pub fn matches_arc(&self, values: &Arc<Vector>) -> bool {
        self.weak.strong_count() > 0 && ptr::eq(self.weak.as_ptr(), Arc::as_ptr(values))
    }

    /// Returns `true` iff both handles are live (`strong_count > 0`) and reference the exact
    /// same `Arc<Vector>` allocation.
    #[inline]
    pub fn is_same_live(&self, other: &Self) -> bool {
        self.weak.strong_count() > 0
            && other.weak.strong_count() > 0
            && Weak::ptr_eq(&self.weak, &other.weak)
    }
}

impl fmt::Debug for SharedDictValuesId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SharedDictValuesId")
            .field("ptr", &self.weak.as_ptr())
            .field("strong_count", &self.weak.strong_count())
            .finish()
    }
}

impl PartialEq for SharedDictValuesId {
    #[inline]
    fn eq(&self, other: &Self) -> bool {
        self.is_same_live(other)
    }
}

/// Global code-space provenance proof attached to [`crate::Form::Dictionary`].
#[derive(Debug, Clone, PartialEq)]
pub enum DictIdentity {
    /// Local / single-file / RowGroup dictionary (including single-file `SHARED_DICT`).
    ///
    /// Strictly forbidden to merge code spaces directly across batches/files.
    Local { instance_id: u64 },
    /// Live in-process shared immutable `Arc<Vector>` dictionary values (cloned/sliced batch).
    SharedValuesArc(SharedDictValuesId),
    /// Cellar table-column global dictionary (`global_dictionary_v1`).
    ///
    /// Cross-file code-space compatible **only** within the exact same
    /// `(table_id, column_id, dict_generation)` where versions are strictly append-only.
    CellarGlobal {
        table_id: TableId,
        column_id: ColumnId,
        dict_generation: u64,
        append_only_version: u64,
    },
}

impl DictIdentity {
    /// Constructs a local / single-file dictionary identity that never merges across batches.
    #[inline]
    pub const fn local(instance_id: u64) -> Self {
        Self::Local { instance_id }
    }

    /// Constructs an unforgeable [`Self::SharedValuesArc`] identity bound to `values`.
    #[inline]
    pub fn from_shared_values(values: &Arc<Vector>) -> Self {
        Self::SharedValuesArc(SharedDictValuesId::new(values))
    }

    /// Constructs a Cellar table-column global dictionary identity (`global_dictionary_v1`).
    #[inline]
    pub const fn cellar_global(
        table_id: TableId,
        column_id: ColumnId,
        dict_generation: u64,
        append_only_version: u64,
    ) -> Self {
        Self::CellarGlobal {
            table_id,
            column_id,
            dict_generation,
            append_only_version,
        }
    }

    /// Determines whether two dictionary batches share a provably compatible integer code space
    /// (`docs/zh/design/query-engine.md` §4.4).
    ///
    /// - `SharedValuesArc` vs `SharedValuesArc`: compatible iff both handles are live
    ///   (`strong_count > 0`) and reference the exact same `Arc<Vector>` allocation.
    /// - `CellarGlobal` vs `CellarGlobal`: compatible iff `(table_id, column_id, dict_generation)`
    ///   are identical (different `append_only_version` values within the same generation remain
    ///   compatible because append-only versions preserve all prefix code mappings).
    /// - All other pairs (including `Local` vs `Local`, even with equal `instance_id` or
    ///   `is_stable == true`) return `false`.
    #[inline]
    pub fn is_code_space_compatible(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::SharedValuesArc(a), Self::SharedValuesArc(b)) => a.is_same_live(b),
            (
                Self::CellarGlobal {
                    table_id: t1,
                    column_id: c1,
                    dict_generation: g1,
                    ..
                },
                Self::CellarGlobal {
                    table_id: t2,
                    column_id: c2,
                    dict_generation: g2,
                    ..
                },
            ) => t1 == t2 && c1 == c2 && g1 == g2,
            _ => false,
        }
    }

    /// Alias for [`Self::is_code_space_compatible`].
    #[inline]
    pub fn is_compatible_with(&self, other: &Self) -> bool {
        self.is_code_space_compatible(other)
    }

    /// Enforces both safety guards required for direct integer-code grouping/hashing/joining:
    /// 1. Both dictionaries must be locally stable (`is_stable == true`), AND
    /// 2. Their global [`DictIdentity`] provenance must be code-space compatible.
    ///
    /// Never allows `is_stable == true` alone to authorize cross-file code merging.
    #[inline]
    pub fn can_merge_codes(
        &self,
        other: &Self,
        self_is_stable: bool,
        other_is_stable: bool,
    ) -> bool {
        self_is_stable && other_is_stable && self.is_code_space_compatible(other)
    }
}

/// Compact dictionary integer code array (`Buffer<u16>` or `Buffer<u32>`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DictCodes {
    UInt16(Buffer<u16>),
    UInt32(Buffer<u32>),
}

impl DictCodes {
    /// Number of logical code entries (rows).
    #[inline]
    pub fn len(&self) -> usize {
        match self {
            Self::UInt16(b) => b.len(),
            Self::UInt32(b) => b.len(),
        }
    }

    /// Returns `true` when zero codes are stored.
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Reads the code at `index` widened to `u32`, or `None` if out of bounds.
    #[inline]
    pub fn get(&self, index: usize) -> Option<u32> {
        match self {
            Self::UInt16(b) => b.as_slice().get(index).copied().map(u32::from),
            Self::UInt32(b) => b.as_slice().get(index).copied(),
        }
    }

    /// Slices codes over `[offset .. offset + len)` (O(1) zero-copy when `Shared`/`Pinned`,
    /// `O(len)` copy when `Owned`; returns empty buffer when `len == 0`).
    pub fn slice(&self, offset: usize, len: usize) -> Result<Self, BrewError> {
        match self {
            Self::UInt16(b) => Ok(Self::UInt16(b.slice(offset, len)?)),
            Self::UInt32(b) => Ok(Self::UInt32(b.slice(offset, len)?)),
        }
    }

    /// Returns `true` if backed by a `Pinned` cache block.
    #[inline]
    pub const fn is_pinned(&self) -> bool {
        match self {
            Self::UInt16(b) => b.is_pinned(),
            Self::UInt32(b) => b.is_pinned(),
        }
    }

    /// Returns a detached copy guaranteed not to hold an [`crate::ErasedBufferPin`].
    #[inline]
    pub fn detach_pin(&self) -> Self {
        match self {
            Self::UInt16(b) => Self::UInt16(b.detach_pin()),
            Self::UInt32(b) => Self::UInt32(b.detach_pin()),
        }
    }

    /// Detaches from any [`crate::ErasedBufferPin`] in place.
    #[inline]
    pub fn detach_pin_in_place(&mut self) {
        match self {
            Self::UInt16(b) => b.detach_pin_in_place(),
            Self::UInt32(b) => b.detach_pin_in_place(),
        }
    }

    /// Exact owned heap capacity bytes.
    #[inline]
    pub fn owned_bytes(&self) -> usize {
        match self {
            Self::UInt16(b) => b.owned_bytes(),
            Self::UInt32(b) => b.owned_bytes(),
        }
    }

    /// Exact backing shared page bytes.
    #[inline]
    pub fn shared_page_bytes(&self) -> usize {
        match self {
            Self::UInt16(b) => b.shared_page_bytes(),
            Self::UInt32(b) => b.shared_page_bytes(),
        }
    }

    /// Exact borrowed pinned slice bytes.
    #[inline]
    pub fn pinned_bytes(&self) -> usize {
        match self {
            Self::UInt16(b) => b.pinned_bytes(),
            Self::UInt32(b) => b.pinned_bytes(),
        }
    }
}
