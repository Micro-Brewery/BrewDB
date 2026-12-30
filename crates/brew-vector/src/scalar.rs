//! Typed scalar values ([`ScalarValue`]) and structured [`Interval`] for
//! [`crate::Form::Constant`] and expression literals.
//!
//! Aligned with `docs/zh/design/server.md` §4.3.1 (`Interval` layout) and
//! `brew_common::LogicalType`:
//! - [`Interval`] is a 16-byte `#[repr(C)]` POD struct (`months: i32`, `days: i32`,
//!   `micros: i64`), replacing opaque `i128` bit-packing.
//! - [`ScalarValue`] implements deterministic logical equality (`Eq`) and hashing
//!   (`Hash`) with canonicalized floating-point values (`-0.0 == +0.0`, `NaN == NaN`),
//!   matching DuckDB / DataFusion conventions for `IN`-lists and `HeldConst` tables.

use std::cmp::Ordering;
use std::hash::{Hash, Hasher};
use std::mem::{align_of, size_of};

use brew_common::{BrewError, LogicalType, MAX_DECIMAL128_PRECISION, StructField, TimeUnit};

use crate::buffer::Pod;

/// Structured calendar + elapsed duration interval (`docs/zh/design/server.md` §4.3.1).
///
/// Exact 16-byte `#[repr(C)]` layout with zero padding bytes (`Pod`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
#[repr(C)]
pub struct Interval {
    /// Signed calendar months (1 year = 12 months).
    pub months: i32,
    /// Signed calendar days.
    pub days: i32,
    /// Signed elapsed microseconds.
    pub micros: i64,
}

const _: () = assert!(size_of::<Interval>() == 16);
const _: () = assert!(align_of::<Interval>() == 8);

// SAFETY: `Interval` is `#[repr(C)]` with `i32` (4B) + `i32` (4B) + `i64` (8B) = 16B,
// zero padding bytes, no drop glue, and every bit pattern is valid.
unsafe impl Pod for Interval {}

impl Interval {
    /// Creates a new structured [`Interval`].
    #[inline]
    pub const fn new(months: i32, days: i32, micros: i64) -> Self {
        Self {
            months,
            days,
            micros,
        }
    }
}

/// Validates that `value` fits within `Decimal128(precision, _)` (`-(10^p - 1)..=(10^p - 1)`).
#[inline]
pub(crate) fn validate_decimal128_value(value: i128, precision: u8) -> Result<(), BrewError> {
    if precision == 0 || precision > MAX_DECIMAL128_PRECISION {
        return Err(BrewError::type_error(format!(
            "DECIMAL128 precision must be in 1..={MAX_DECIMAL128_PRECISION}, got {precision}"
        )));
    }
    let limit = 10u128.pow(u32::from(precision));
    if value == i128::MIN || value.unsigned_abs() >= limit {
        return Err(BrewError::type_error(format!(
            "DECIMAL128 value {value} overflows precision {precision} (must satisfy |v| < 10^{precision})"
        )));
    }
    Ok(())
}

/// Canonicalizes `f32` bits for deterministic logical equality and hashing:
/// `-0.0` normalizes to `+0.0`; all `NaN` bit patterns normalize to canonical `f32::NAN`.
#[inline]
fn canonical_f32_bits(v: f32) -> u32 {
    if v == 0.0 {
        0.0f32.to_bits()
    } else if v.is_nan() {
        f32::NAN.to_bits()
    } else {
        v.to_bits()
    }
}

/// Canonicalizes `f64` bits for deterministic logical equality and hashing:
/// `-0.0` normalizes to `+0.0`; all `NaN` bit patterns normalize to canonical `f64::NAN`.
#[inline]
fn canonical_f64_bits(v: f64) -> u64 {
    if v == 0.0 {
        0.0f64.to_bits()
    } else if v.is_nan() {
        f64::NAN.to_bits()
    } else {
        v.to_bits()
    }
}

/// Deterministic total ordering for `f32` (`-0.0 == +0.0`, all `NaN` equal and > `+inf`).
#[inline]
fn logical_cmp_f32(a: f32, b: f32) -> Ordering {
    let a = if a == 0.0 {
        0.0f32
    } else if a.is_nan() {
        f32::NAN
    } else {
        a
    };
    let b = if b == 0.0 {
        0.0f32
    } else if b.is_nan() {
        f32::NAN
    } else {
        b
    };
    a.total_cmp(&b)
}

/// Deterministic total ordering for `f64` (`-0.0 == +0.0`, all `NaN` equal and > `+inf`).
#[inline]
fn logical_cmp_f64(a: f64, b: f64) -> Ordering {
    let a = if a == 0.0 {
        0.0f64
    } else if a.is_nan() {
        f64::NAN
    } else {
        a
    };
    let b = if b == 0.0 {
        0.0f64
    } else if b.is_nan() {
        f64::NAN
    } else {
        b
    };
    a.total_cmp(&b)
}

/// Strongly-typed scalar value paired with a canonical [`LogicalType`].
///
/// Implements deterministic logical [`PartialEq`], [`Eq`], and [`Hash`] (`-0.0 == +0.0`
/// and `NaN == NaN`) so `ScalarValue` can be stored directly in `HashSet` / `HashMap`
/// for `IN`-list lookup tables and `HeldConst` caches.
#[derive(Debug, Clone)]
pub enum ScalarValue {
    /// Typed SQL `NULL` value.
    Null(LogicalType),
    Bool(bool),
    Int8(i8),
    Int16(i16),
    Int32(i32),
    Int64(i64),
    Int128(i128),
    UInt8(u8),
    UInt16(u16),
    UInt32(u32),
    UInt64(u64),
    Float32(f32),
    Float64(f64),
    Decimal128 {
        value: i128,
        precision: u8,
        scale: i8,
    },
    Date32(i32),
    Time64 {
        value: i64,
        unit: TimeUnit,
    },
    Timestamp {
        value: i64,
        unit: TimeUnit,
        timezone: Option<String>,
    },
    Interval(Interval),
    Uuid(u128),
    Utf8(String),
    Binary(Vec<u8>),
    FixedSizeBinary(Vec<u8>),
    List {
        element_type: LogicalType,
        values: Vec<ScalarValue>,
    },
    Struct {
        fields: Vec<StructField>,
        values: Vec<ScalarValue>,
    },
}

impl ScalarValue {
    /// Returns the canonical [`LogicalType`] of this scalar value.
    ///
    /// Note: for [`Self::FixedSizeBinary`], lengths exceeding `u32::MAX` saturate to
    /// `u32::MAX`; call [`Self::validate`] to enforce exact `1..=u32::MAX` bounds.
    pub fn logical_type(&self) -> LogicalType {
        match self {
            Self::Null(ty) => ty.clone(),
            Self::Bool(_) => LogicalType::Bool,
            Self::Int8(_) => LogicalType::Int8,
            Self::Int16(_) => LogicalType::Int16,
            Self::Int32(_) => LogicalType::Int32,
            Self::Int64(_) => LogicalType::Int64,
            Self::Int128(_) => LogicalType::Int128,
            Self::UInt8(_) => LogicalType::UInt8,
            Self::UInt16(_) => LogicalType::UInt16,
            Self::UInt32(_) => LogicalType::UInt32,
            Self::UInt64(_) => LogicalType::UInt64,
            Self::Float32(_) => LogicalType::Float32,
            Self::Float64(_) => LogicalType::Float64,
            Self::Decimal128 {
                precision, scale, ..
            } => LogicalType::Decimal128 {
                precision: *precision,
                scale: *scale,
            },
            Self::Date32(_) => LogicalType::Date32,
            Self::Time64 { unit, .. } => LogicalType::Time64(*unit),
            Self::Timestamp { unit, timezone, .. } => LogicalType::Timestamp {
                unit: *unit,
                timezone: timezone.clone(),
            },
            Self::Interval(_) => LogicalType::Interval,
            Self::Uuid(_) => LogicalType::Uuid,
            Self::Utf8(_) => LogicalType::Utf8,
            Self::Binary(_) => LogicalType::Binary,
            Self::FixedSizeBinary(bytes) => {
                LogicalType::FixedSizeBinary(u32::try_from(bytes.len()).unwrap_or(u32::MAX))
            }
            Self::List { element_type, .. } => LogicalType::List(Box::new(element_type.clone())),
            Self::Struct { fields, .. } => LogicalType::Struct(fields.clone()),
        }
    }

    /// Returns `true` if this scalar represents SQL `NULL`.
    #[inline]
    pub const fn is_null(&self) -> bool {
        matches!(self, Self::Null(_))
    }

    /// Validates this scalar's internal type and value invariants recursively:
    /// - `Decimal128`: enforces `precision in 1..=38`, `scale in 0..=precision`, AND
    ///   `|value| < 10^precision` (`value != i128::MIN`).
    /// - `FixedSizeBinary`: enforces `1 <= bytes.len() <= u32::MAX` without `as u32` truncation.
    /// - `List` / `Struct`: recursively validates element/field types and `StructField::nullable`.
    pub fn validate(&self) -> Result<(), BrewError> {
        if let Self::FixedSizeBinary(bytes) = self {
            let len_u32 = u32::try_from(bytes.len()).map_err(|_| {
                BrewError::type_error(format!(
                    "FixedSizeBinary scalar length {} exceeds u32::MAX",
                    bytes.len()
                ))
            })?;
            if len_u32 == 0 {
                return Err(BrewError::type_error(
                    "FixedSizeBinary scalar length must be greater than 0",
                ));
            }
            return Ok(());
        }

        let ty = self.logical_type();
        ty.validate()?;

        match self {
            Self::Decimal128 {
                value, precision, ..
            } => {
                validate_decimal128_value(*value, *precision)?;
            }
            Self::List {
                element_type,
                values,
            } => {
                for v in values {
                    v.validate()?;
                    if !v.matches_logical_type(element_type) {
                        return Err(BrewError::type_error(format!(
                            "List scalar element type `{}` does not match declared element type `{element_type}`",
                            v.logical_type()
                        )));
                    }
                }
            }
            Self::Struct { fields, values } => {
                if fields.len() != values.len() {
                    return Err(BrewError::invalid_input(format!(
                        "Struct scalar has {} field(s) but {} value(s)",
                        fields.len(),
                        values.len()
                    )));
                }
                for (field, val) in fields.iter().zip(values.iter()) {
                    val.validate()?;
                    if !val.matches_logical_type(&field.data_type) {
                        return Err(BrewError::type_error(format!(
                            "Struct scalar field `{}` type `{}` does not match `{}`",
                            field.name,
                            val.logical_type(),
                            field.data_type
                        )));
                    }
                    if !field.nullable && val.is_null() {
                        return Err(BrewError::constraint_violation(format!(
                            "Struct scalar field `{}` is non-nullable but received NULL",
                            field.name
                        )));
                    }
                }
            }
            _ => {}
        }
        Ok(())
    }

    /// Checks whether this scalar is type-compatible with `expected`.
    pub fn matches_logical_type(&self, expected: &LogicalType) -> bool {
        match self {
            Self::Null(ty) => ty == expected || ty.is_null(),
            Self::FixedSizeBinary(bytes) => {
                matches!(expected, LogicalType::FixedSizeBinary(w) if u32::try_from(bytes.len()).ok() == Some(*w))
            }
            _ => &self.logical_type() == expected,
        }
    }

    /// Deterministic logical equality (`-0.0 == +0.0`, `NaN == NaN`).
    #[inline]
    pub fn logical_eq(&self, other: &Self) -> bool {
        self == other
    }

    /// Deterministic logical hash consistent with [`Self::logical_eq`].
    #[inline]
    pub fn logical_hash<H: Hasher>(&self, state: &mut H) {
        self.hash(state);
    }

    /// Deterministic logical ordering for same-variant scalars (`-0.0 == +0.0`, `NaN > +inf`).
    ///
    /// Returns `None` when the two scalars have incompatible variants or mismatched
    /// type parameters (e.g., different decimal scale or timestamp unit/timezone).
    pub fn logical_cmp(&self, other: &Self) -> Option<Ordering> {
        match (self, other) {
            (Self::Null(a), Self::Null(b)) if a == b => Some(Ordering::Equal),
            (Self::Bool(a), Self::Bool(b)) => Some(a.cmp(b)),
            (Self::Int8(a), Self::Int8(b)) => Some(a.cmp(b)),
            (Self::Int16(a), Self::Int16(b)) => Some(a.cmp(b)),
            (Self::Int32(a), Self::Int32(b)) => Some(a.cmp(b)),
            (Self::Int64(a), Self::Int64(b)) => Some(a.cmp(b)),
            (Self::Int128(a), Self::Int128(b)) => Some(a.cmp(b)),
            (Self::UInt8(a), Self::UInt8(b)) => Some(a.cmp(b)),
            (Self::UInt16(a), Self::UInt16(b)) => Some(a.cmp(b)),
            (Self::UInt32(a), Self::UInt32(b)) => Some(a.cmp(b)),
            (Self::UInt64(a), Self::UInt64(b)) => Some(a.cmp(b)),
            (Self::Float32(a), Self::Float32(b)) => Some(logical_cmp_f32(*a, *b)),
            (Self::Float64(a), Self::Float64(b)) => Some(logical_cmp_f64(*a, *b)),
            (
                Self::Decimal128 {
                    value: a,
                    precision: p1,
                    scale: s1,
                },
                Self::Decimal128 {
                    value: b,
                    precision: p2,
                    scale: s2,
                },
            ) if p1 == p2 && s1 == s2 => Some(a.cmp(b)),
            (Self::Date32(a), Self::Date32(b)) => Some(a.cmp(b)),
            (Self::Time64 { value: a, unit: u1 }, Self::Time64 { value: b, unit: u2 })
                if u1 == u2 =>
            {
                Some(a.cmp(b))
            }
            (
                Self::Timestamp {
                    value: a,
                    unit: u1,
                    timezone: tz1,
                },
                Self::Timestamp {
                    value: b,
                    unit: u2,
                    timezone: tz2,
                },
            ) if u1 == u2 && tz1 == tz2 => Some(a.cmp(b)),
            (Self::Interval(a), Self::Interval(b)) => Some(a.cmp(b)),
            (Self::Uuid(a), Self::Uuid(b)) => Some(a.cmp(b)),
            (Self::Utf8(a), Self::Utf8(b)) => Some(a.cmp(b)),
            (Self::Binary(a), Self::Binary(b)) => Some(a.cmp(b)),
            (Self::FixedSizeBinary(a), Self::FixedSizeBinary(b)) if a.len() == b.len() => {
                Some(a.cmp(b))
            }
            (
                Self::List {
                    element_type: t1,
                    values: a,
                },
                Self::List {
                    element_type: t2,
                    values: b,
                },
            ) if t1 == t2 => {
                for (va, vb) in a.iter().zip(b.iter()) {
                    let ord = va.logical_cmp(vb)?;
                    if ord != Ordering::Equal {
                        return Some(ord);
                    }
                }
                Some(a.len().cmp(&b.len()))
            }
            (
                Self::Struct {
                    fields: f1,
                    values: a,
                },
                Self::Struct {
                    fields: f2,
                    values: b,
                },
            ) if f1 == f2 => {
                for (va, vb) in a.iter().zip(b.iter()) {
                    let ord = va.logical_cmp(vb)?;
                    if ord != Ordering::Equal {
                        return Some(ord);
                    }
                }
                Some(a.len().cmp(&b.len()))
            }
            _ => None,
        }
    }

    /// Heap bytes exclusively owned by this scalar's dynamic payloads.
    pub fn owned_bytes(&self) -> usize {
        match self {
            Self::Utf8(s) => s.capacity(),
            Self::Binary(b) | Self::FixedSizeBinary(b) => b.capacity(),
            Self::Timestamp {
                timezone: Some(tz), ..
            } => tz.capacity(),
            Self::List { values, .. } => {
                values.capacity() * size_of::<Self>()
                    + values.iter().map(Self::owned_bytes).sum::<usize>()
            }
            Self::Struct { fields, values } => {
                fields.capacity() * size_of::<StructField>()
                    + fields.iter().map(|f| f.name.capacity()).sum::<usize>()
                    + values.capacity() * size_of::<Self>()
                    + values.iter().map(Self::owned_bytes).sum::<usize>()
            }
            _ => 0,
        }
    }
}

impl PartialEq for ScalarValue {
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Null(a), Self::Null(b)) => a == b,
            (Self::Bool(a), Self::Bool(b)) => a == b,
            (Self::Int8(a), Self::Int8(b)) => a == b,
            (Self::Int16(a), Self::Int16(b)) => a == b,
            (Self::Int32(a), Self::Int32(b)) => a == b,
            (Self::Int64(a), Self::Int64(b)) => a == b,
            (Self::Int128(a), Self::Int128(b)) => a == b,
            (Self::UInt8(a), Self::UInt8(b)) => a == b,
            (Self::UInt16(a), Self::UInt16(b)) => a == b,
            (Self::UInt32(a), Self::UInt32(b)) => a == b,
            (Self::UInt64(a), Self::UInt64(b)) => a == b,
            (Self::Float32(a), Self::Float32(b)) => {
                canonical_f32_bits(*a) == canonical_f32_bits(*b)
            }
            (Self::Float64(a), Self::Float64(b)) => {
                canonical_f64_bits(*a) == canonical_f64_bits(*b)
            }
            (
                Self::Decimal128 {
                    value: v1,
                    precision: p1,
                    scale: s1,
                },
                Self::Decimal128 {
                    value: v2,
                    precision: p2,
                    scale: s2,
                },
            ) => v1 == v2 && p1 == p2 && s1 == s2,
            (Self::Date32(a), Self::Date32(b)) => a == b,
            (
                Self::Time64 {
                    value: v1,
                    unit: u1,
                },
                Self::Time64 {
                    value: v2,
                    unit: u2,
                },
            ) => v1 == v2 && u1 == u2,
            (
                Self::Timestamp {
                    value: v1,
                    unit: u1,
                    timezone: tz1,
                },
                Self::Timestamp {
                    value: v2,
                    unit: u2,
                    timezone: tz2,
                },
            ) => v1 == v2 && u1 == u2 && tz1 == tz2,
            (Self::Interval(a), Self::Interval(b)) => a == b,
            (Self::Uuid(a), Self::Uuid(b)) => a == b,
            (Self::Utf8(a), Self::Utf8(b)) => a == b,
            (Self::Binary(a), Self::Binary(b)) => a == b,
            (Self::FixedSizeBinary(a), Self::FixedSizeBinary(b)) => a == b,
            (
                Self::List {
                    element_type: t1,
                    values: v1,
                },
                Self::List {
                    element_type: t2,
                    values: v2,
                },
            ) => t1 == t2 && v1 == v2,
            (
                Self::Struct {
                    fields: f1,
                    values: v1,
                },
                Self::Struct {
                    fields: f2,
                    values: v2,
                },
            ) => f1 == f2 && v1 == v2,
            _ => false,
        }
    }
}

impl Eq for ScalarValue {}

impl Hash for ScalarValue {
    fn hash<H: Hasher>(&self, state: &mut H) {
        std::mem::discriminant(self).hash(state);
        match self {
            Self::Null(ty) => ty.hash(state),
            Self::Bool(v) => v.hash(state),
            Self::Int8(v) => v.hash(state),
            Self::Int16(v) => v.hash(state),
            Self::Int32(v) => v.hash(state),
            Self::Int64(v) => v.hash(state),
            Self::Int128(v) => v.hash(state),
            Self::UInt8(v) => v.hash(state),
            Self::UInt16(v) => v.hash(state),
            Self::UInt32(v) => v.hash(state),
            Self::UInt64(v) => v.hash(state),
            Self::Float32(v) => canonical_f32_bits(*v).hash(state),
            Self::Float64(v) => canonical_f64_bits(*v).hash(state),
            Self::Decimal128 {
                value,
                precision,
                scale,
            } => {
                value.hash(state);
                precision.hash(state);
                scale.hash(state);
            }
            Self::Date32(v) => v.hash(state),
            Self::Time64 { value, unit } => {
                value.hash(state);
                unit.hash(state);
            }
            Self::Timestamp {
                value,
                unit,
                timezone,
            } => {
                value.hash(state);
                unit.hash(state);
                timezone.hash(state);
            }
            Self::Interval(v) => v.hash(state),
            Self::Uuid(v) => v.hash(state),
            Self::Utf8(v) => v.hash(state),
            Self::Binary(v) | Self::FixedSizeBinary(v) => v.hash(state),
            Self::List {
                element_type,
                values,
            } => {
                element_type.hash(state);
                values.hash(state);
            }
            Self::Struct { fields, values } => {
                fields.hash(state);
                values.hash(state);
            }
        }
    }
}
