//! Canonical logical type system (`LogicalType`) and semantic rules.
//!
//! Aligned with `docs/zh/design/workspace.md` §4.4, `vector-engine.md`, and
//! `server.md` §4.3.1 (PG Wire OID mappings).

use std::collections::BTreeSet;
use std::fmt;

use crate::error::BrewError;

/// Maximum decimal precision supported by 128-bit fixed-point decimals.
pub const MAX_DECIMAL128_PRECISION: u8 = 38;

/// Temporal resolution unit for `Time64` and `Timestamp`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum TimeUnit {
    Second,
    Millisecond,
    Microsecond,
    Nanosecond,
}

impl TimeUnit {
    /// Short display suffix (`s`, `ms`, `us`, `ns`).
    #[inline]
    pub const fn suffix(self) -> &'static str {
        match self {
            Self::Second => "s",
            Self::Millisecond => "ms",
            Self::Microsecond => "us",
            Self::Nanosecond => "ns",
        }
    }

    /// Number of nanoseconds per single unit tick.
    #[inline]
    pub const fn nanos_per_unit(self) -> i64 {
        match self {
            Self::Second => 1_000_000_000,
            Self::Millisecond => 1_000_000,
            Self::Microsecond => 1_000,
            Self::Nanosecond => 1,
        }
    }
}

impl fmt::Display for TimeUnit {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.suffix())
    }
}

/// Named field inside a [`LogicalType::Struct`].
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct StructField {
    pub name: String,
    pub data_type: LogicalType,
    pub nullable: bool,
}

impl StructField {
    pub fn new(name: impl Into<String>, data_type: LogicalType, nullable: bool) -> Self {
        Self {
            name: name.into(),
            data_type,
            nullable,
        }
    }
}

/// Single authoritative logical data type across BrewDB.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum LogicalType {
    /// Untyped SQL `NULL` literal type.
    Null,
    /// Boolean (`true` / `false`).
    Bool,
    /// 8-bit signed integer.
    Int8,
    /// 16-bit signed integer.
    Int16,
    /// 32-bit signed integer.
    Int32,
    /// 64-bit signed integer.
    Int64,
    /// 128-bit signed integer.
    Int128,
    /// 8-bit unsigned integer.
    UInt8,
    /// 16-bit unsigned integer.
    UInt16,
    /// 32-bit unsigned integer.
    UInt32,
    /// 64-bit unsigned integer.
    UInt64,
    /// 32-bit IEEE-754 floating point.
    Float32,
    /// 64-bit IEEE-754 floating point.
    Float64,
    /// Fixed-point 128-bit decimal with precision `1..=38` and scale `0..=precision`.
    Decimal128 { precision: u8, scale: i8 },
    /// Calendar date stored as 32-bit signed days since `1970-01-01`.
    Date32,
    /// Time of day stored as 64-bit signed ticks in `TimeUnit`.
    Time64(TimeUnit),
    /// Timestamp with unit and optional IANA/offset timezone.
    Timestamp {
        unit: TimeUnit,
        timezone: Option<String>,
    },
    /// Calendar + elapsed duration interval.
    Interval,
    /// 128-bit UUID value.
    Uuid,
    /// Variable-length UTF-8 string (`VARCHAR`).
    Utf8,
    /// Variable-length raw binary (`BLOB` / `BYTEA`).
    Binary,
    /// Fixed-width raw binary (`n > 0` bytes).
    FixedSizeBinary(u32),
    /// Homogeneous variable-length list (`LIST<T>`).
    List(Box<LogicalType>),
    /// Named composite record (`STRUCT<...>`).
    Struct(Vec<StructField>),
}

impl LogicalType {
    /// Alias constructor for [`LogicalType::Utf8`] (`VARCHAR` / `STRING`).
    #[inline]
    pub const fn string() -> Self {
        Self::Utf8
    }

    /// Validates type parameters recursively (decimal precision/scale, binary width, struct field names).
    pub fn validate(&self) -> Result<(), BrewError> {
        match self {
            Self::Decimal128 { precision, scale } => {
                if *precision == 0 || *precision > MAX_DECIMAL128_PRECISION {
                    return Err(BrewError::type_error(format!(
                        "DECIMAL128 precision must be in 1..={MAX_DECIMAL128_PRECISION}, got {precision}"
                    )));
                }
                if *scale < 0 || (*scale as u8) > *precision {
                    return Err(BrewError::type_error(format!(
                        "DECIMAL128 scale must be in 0..={precision}, got {scale}"
                    )));
                }
                Ok(())
            }
            Self::FixedSizeBinary(len) => {
                if *len == 0 {
                    return Err(BrewError::type_error(
                        "FixedSizeBinary length must be greater than 0",
                    ));
                }
                Ok(())
            }
            Self::Timestamp {
                timezone: Some(tz), ..
            } => {
                if tz.trim().is_empty() {
                    return Err(BrewError::type_error(
                        "Timestamp timezone must not be empty when specified",
                    ));
                }
                Ok(())
            }
            Self::List(elem) => elem.validate(),
            Self::Struct(fields) => {
                let mut seen = BTreeSet::new();
                for field in fields {
                    if field.name.is_empty() {
                        return Err(BrewError::type_error("Struct field name must not be empty"));
                    }
                    if !seen.insert(field.name.as_str()) {
                        return Err(BrewError::type_error(format!(
                            "duplicate Struct field name `{}`",
                            field.name
                        )));
                    }
                    field.data_type.validate()?;
                }
                Ok(())
            }
            _ => Ok(()),
        }
    }

    #[inline]
    pub const fn is_null(&self) -> bool {
        matches!(self, Self::Null)
    }

    #[inline]
    pub const fn is_signed_integer(&self) -> bool {
        matches!(
            self,
            Self::Int8 | Self::Int16 | Self::Int32 | Self::Int64 | Self::Int128
        )
    }

    #[inline]
    pub const fn is_unsigned_integer(&self) -> bool {
        matches!(
            self,
            Self::UInt8 | Self::UInt16 | Self::UInt32 | Self::UInt64
        )
    }

    #[inline]
    pub const fn is_integer(&self) -> bool {
        self.is_signed_integer() || self.is_unsigned_integer()
    }

    #[inline]
    pub const fn is_float(&self) -> bool {
        matches!(self, Self::Float32 | Self::Float64)
    }

    #[inline]
    pub const fn is_numeric(&self) -> bool {
        self.is_integer() || self.is_float() || matches!(self, Self::Decimal128 { .. })
    }

    #[inline]
    pub const fn is_temporal(&self) -> bool {
        matches!(
            self,
            Self::Date32 | Self::Time64(_) | Self::Timestamp { .. } | Self::Interval
        )
    }

    #[inline]
    pub const fn is_nested(&self) -> bool {
        matches!(self, Self::List(_) | Self::Struct(_))
    }

    /// Returns the fixed byte width for inline POD/fixed-width types, or `None` for variable/nested types.
    #[inline]
    pub const fn fixed_byte_width(&self) -> Option<usize> {
        match self {
            Self::Null => Some(0),
            Self::Bool | Self::Int8 | Self::UInt8 => Some(1),
            Self::Int16 | Self::UInt16 => Some(2),
            Self::Int32 | Self::UInt32 | Self::Float32 | Self::Date32 => Some(4),
            Self::Int64
            | Self::UInt64
            | Self::Float64
            | Self::Time64(_)
            | Self::Timestamp { .. } => Some(8),
            Self::Int128 | Self::Decimal128 { .. } | Self::Interval | Self::Uuid => Some(16),
            Self::FixedSizeBinary(n) => Some(*n as usize),
            Self::Utf8 | Self::Binary | Self::List(_) | Self::Struct(_) => None,
        }
    }

    #[inline]
    pub const fn is_fixed_width(&self) -> bool {
        self.fixed_byte_width().is_some()
    }

    /// Whether values of this type define a total SQL ordering for `ORDER BY` / range comparisons.
    pub fn is_orderable(&self) -> bool {
        match self {
            Self::List(elem) => elem.is_orderable(),
            Self::Struct(fields) => fields.iter().all(|f| f.data_type.is_orderable()),
            _ => true,
        }
    }

    /// Whether values of this type support deterministic logical hashing for `GROUP BY` / `JOIN`.
    pub fn is_hashable(&self) -> bool {
        match self {
            Self::List(elem) => elem.is_hashable(),
            Self::Struct(fields) => fields.iter().all(|f| f.data_type.is_hashable()),
            _ => true,
        }
    }

    /// Returns `true` if `self` can be implicitly widened / coerced to `target`
    /// without unexpected narrowing.
    pub fn can_implicitly_cast_to(&self, target: &Self) -> bool {
        if self == target || matches!(self, Self::Null) {
            return true;
        }
        match (self, target) {
            // Signed integer widening
            (Self::Int8, Self::Int16 | Self::Int32 | Self::Int64 | Self::Int128) => true,
            (Self::Int16, Self::Int32 | Self::Int64 | Self::Int128) => true,
            (Self::Int32, Self::Int64 | Self::Int128) => true,
            (Self::Int64, Self::Int128) => true,

            // Unsigned integer widening
            (Self::UInt8, Self::UInt16 | Self::UInt32 | Self::UInt64) => true,
            (Self::UInt16, Self::UInt32 | Self::UInt64) => true,
            (Self::UInt32, Self::UInt64) => true,

            // Unsigned to strictly wider signed integer
            (Self::UInt8, Self::Int16 | Self::Int32 | Self::Int64 | Self::Int128) => true,
            (Self::UInt16, Self::Int32 | Self::Int64 | Self::Int128) => true,
            (Self::UInt32, Self::Int64 | Self::Int128) => true,
            (Self::UInt64, Self::Int128) => true,

            // Float widening & numeric to float
            (Self::Float32, Self::Float64) => true,
            (
                Self::Int8 | Self::Int16 | Self::UInt8 | Self::UInt16,
                Self::Float32 | Self::Float64,
            ) => true,
            (
                Self::Int32
                | Self::Int64
                | Self::Int128
                | Self::UInt32
                | Self::UInt64
                | Self::Decimal128 { .. },
                Self::Float64,
            ) => true,

            // Decimal widening (both integer digits and fractional digits must fit)
            (
                Self::Decimal128 {
                    precision: p1,
                    scale: s1,
                },
                Self::Decimal128 {
                    precision: p2,
                    scale: s2,
                },
            ) => {
                let int1 = i16::from(*p1) - i16::from(*s1);
                let int2 = i16::from(*p2) - i16::from(*s2);
                int2 >= int1 && *s2 >= *s1
            }

            // Integer to Decimal128 if decimal integer digits can hold the max width
            (int_ty, Self::Decimal128 { precision, scale }) if int_ty.is_integer() => {
                let needed_digits: i16 = match int_ty {
                    Self::Int8 | Self::UInt8 => 3,
                    Self::Int16 | Self::UInt16 => 5,
                    Self::Int32 | Self::UInt32 => 10,
                    Self::Int64 => 19,
                    Self::UInt64 => 20,
                    Self::Int128 => 38,
                    _ => return false,
                };
                i16::from(*precision) - i16::from(*scale) >= needed_digits
            }

            // Temporal widening
            (Self::Date32, Self::Timestamp { .. }) => true,
            (
                Self::Timestamp {
                    unit: u1,
                    timezone: tz1,
                },
                Self::Timestamp {
                    unit: u2,
                    timezone: tz2,
                },
            ) => u2 >= u1 && tz1 == tz2,
            (Self::Time64(u1), Self::Time64(u2)) => u2 >= u1,

            // Binary widening
            (Self::FixedSizeBinary(_), Self::Binary) => true,

            // Recursive nested types
            (Self::List(a), Self::List(b)) => a.can_implicitly_cast_to(b),
            (Self::Struct(a), Self::Struct(b)) => {
                a.len() == b.len()
                    && a.iter().zip(b.iter()).all(|(fa, fb)| {
                        fa.name == fb.name && fa.data_type.can_implicitly_cast_to(&fb.data_type)
                    })
            }
            _ => false,
        }
    }

    /// Finds the deterministic least common supertype of two logical types for binary expressions / `UNION`.
    pub fn common_supertype(&self, other: &Self) -> Option<Self> {
        if self == other {
            return Some(self.clone());
        }
        if matches!(self, Self::Null) {
            return Some(other.clone());
        }
        if matches!(other, Self::Null) {
            return Some(self.clone());
        }
        if self.can_implicitly_cast_to(other) {
            return Some(other.clone());
        }
        if other.can_implicitly_cast_to(self) {
            return Some(self.clone());
        }

        match (self, other) {
            // Mixed signed/unsigned integers -> smallest wider signed integer
            (a, b) if a.is_integer() && b.is_integer() => {
                let candidates = [Self::Int16, Self::Int32, Self::Int64, Self::Int128];
                candidates
                    .into_iter()
                    .find(|c| a.can_implicitly_cast_to(c) && b.can_implicitly_cast_to(c))
            }
            // Mixed Decimal128 -> smallest Decimal128 containing both integer & fractional digits
            (
                Self::Decimal128 {
                    precision: p1,
                    scale: s1,
                },
                Self::Decimal128 {
                    precision: p2,
                    scale: s2,
                },
            ) => {
                let int_digits =
                    (i16::from(*p1) - i16::from(*s1)).max(i16::from(*p2) - i16::from(*s2));
                let scale = (*s1).max(*s2);
                let prec = int_digits + i16::from(scale);
                if prec <= i16::from(MAX_DECIMAL128_PRECISION) {
                    Some(Self::Decimal128 {
                        precision: prec as u8,
                        scale,
                    })
                } else {
                    Some(Self::Float64)
                }
            }
            // Any other numeric mix falls back to Float64
            (a, b) if a.is_numeric() && b.is_numeric() => Some(Self::Float64),
            // FixedSizeBinary with differing widths -> Binary
            (Self::FixedSizeBinary(_), Self::FixedSizeBinary(_)) => Some(Self::Binary),
            // Recursive List
            (Self::List(a), Self::List(b)) => {
                a.common_supertype(b).map(|t| Self::List(Box::new(t)))
            }
            _ => None,
        }
    }
}

impl fmt::Display for LogicalType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Null => f.write_str("NULL"),
            Self::Bool => f.write_str("BOOLEAN"),
            Self::Int8 => f.write_str("INT8"),
            Self::Int16 => f.write_str("INT16"),
            Self::Int32 => f.write_str("INT32"),
            Self::Int64 => f.write_str("INT64"),
            Self::Int128 => f.write_str("INT128"),
            Self::UInt8 => f.write_str("UINT8"),
            Self::UInt16 => f.write_str("UINT16"),
            Self::UInt32 => f.write_str("UINT32"),
            Self::UInt64 => f.write_str("UINT64"),
            Self::Float32 => f.write_str("FLOAT32"),
            Self::Float64 => f.write_str("FLOAT64"),
            Self::Decimal128 { precision, scale } => write!(f, "DECIMAL({precision}, {scale})"),
            Self::Date32 => f.write_str("DATE"),
            Self::Time64(unit) => write!(f, "TIME({unit})"),
            Self::Timestamp { unit, timezone } => match timezone {
                Some(tz) => write!(f, "TIMESTAMP({unit}, '{tz}')"),
                None => write!(f, "TIMESTAMP({unit})"),
            },
            Self::Interval => f.write_str("INTERVAL"),
            Self::Uuid => f.write_str("UUID"),
            Self::Utf8 => f.write_str("VARCHAR"),
            Self::Binary => f.write_str("BINARY"),
            Self::FixedSizeBinary(n) => write!(f, "FIXED_BINARY({n})"),
            Self::List(elem) => write!(f, "LIST<{elem}>"),
            Self::Struct(fields) => {
                f.write_str("STRUCT<")?;
                for (i, field) in fields.iter().enumerate() {
                    if i > 0 {
                        f.write_str(", ")?;
                    }
                    write!(f, "{}: {}", field.name, field.data_type)?;
                }
                f.write_str(">")
            }
        }
    }
}
