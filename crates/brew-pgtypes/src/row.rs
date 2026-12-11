//! PostgreSQL type mapping, output settings, and scalar value text formatting.
//!
//! Maps Brew logical types to PostgreSQL OIDs/typmods ([`pg_type`], [`encodable`]) and formats
//! individual [`Value`]s to PostgreSQL text representation ([`text_value`]) without depending on
//! columnar vector storage. The columnar wire `DataRow` encoder lives in `brew-protocol-pg`.

use brew_common::{LogicalType, SqlState, Value, time_tz, uuid};

use crate::array::{Array, ArrayDim, array_out};
use crate::datetime::{
    DateFormat, Interval, IntervalStyle, TimeZone, date_from_unix, date_out, interval_out,
    time_out, timestamp_from_unix, timestamp_out, timestamptz_out, timetz_out,
};
use crate::error::TypeError;
use crate::float::{float4_out, float8_out};
use crate::generated::oids;
use crate::number::{int_out, u64_out};
use crate::numeric::{Numeric, decimal_out, numeric_out};
use crate::reg::{RegKind, reg_out_oid};
use crate::scalar::{ByteaOutput, bool_out, bytea_out, char_out, uuid_out};
use crate::types::{Oid, PgType, TypeInfo, format_type};
use crate::typmod::numeric_typmod;

/// The settings of the session that the text output reads.
#[derive(Clone, Copy)]
pub struct OutputSettings<'a> {
    /// `DateStyle`.
    pub date_format: DateFormat,
    /// `IntervalStyle`.
    pub interval_style: IntervalStyle,
    /// `extra_float_digits`.
    pub extra_float_digits: i32,
    /// `bytea_output`.
    pub bytea_output: ByteaOutput,
    /// `TimeZone`, for `timestamptz`.
    pub time_zone: &'a dyn TimeZone,
}

impl std::fmt::Debug for OutputSettings<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("OutputSettings")
            .field("date_format", &self.date_format)
            .field("interval_style", &self.interval_style)
            .field("extra_float_digits", &self.extra_float_digits)
            .field("bytea_output", &self.bytea_output)
            .finish_non_exhaustive()
    }
}

/// What an encoder does with the values of one column.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Kind {
    Bool,
    Char,
    Int2,
    Int4,
    Int8,
    Oid,
    Float4,
    Float8,
    Decimal(u32),
    Numeric,
    Text,
    Jsonb,
    Bytea,
    Date,
    Time,
    TimeTz,
    Timestamp,
    TimestampTz,
    Interval,
    Uuid,
    Array,
    Vector,
    Reg(RegKind),
    Null,
    Record,
    Display,
}

/// The PostgreSQL type that a column of a brew type is sent as, with its typmod.
///
/// Each brew type with a PostgreSQL type of the same values gets that type. The unsigned integer
/// types get the next signed type that holds all their values, and the integers of 64 bits or more
/// without a sign or of 128 bits get `numeric`. A list gets the array type of its element type,
/// with the typmod of the element as PostgreSQL does, when the element type has an array type and
/// is not itself a list. A struct gets `record`, the type of a row with no named composite type.
/// The other brew types, such as the nested lists, the maps and the enums, get `text` until their
/// PostgreSQL types come.
pub fn pg_type(logical: &LogicalType) -> PgType {
    use LogicalType as L;
    let (oid, typmod) = match logical {
        L::List(element) | L::Array(element, _) => {
            let element = pg_type(element);
            match TypeInfo::get(element.oid).map(|info| info.array) {
                Some(array) if array != 0 => (array, element.typmod),
                _ => (oids::TEXT, -1),
            }
        }
        L::Boolean => (oids::BOOL, -1),
        L::TinyInt | L::SmallInt | L::UTinyInt => (oids::INT2, -1),
        L::Integer | L::USmallInt => (oids::INT4, -1),
        L::BigInt | L::UInteger => (oids::INT8, -1),
        L::UBigInt | L::HugeInt | L::UHugeInt => (oids::NUMERIC, -1),
        L::Float => (oids::FLOAT4, -1),
        L::Double => (oids::FLOAT8, -1),
        L::Decimal { width, scale } => {
            (oids::NUMERIC, numeric_typmod(i32::from(*width), i32::from(*scale)))
        }
        L::Numeric => (oids::NUMERIC, -1),
        L::Blob => (oids::BYTEA, -1),
        L::Uuid => (oids::UUID, -1),
        L::Date => (oids::DATE, -1),
        L::Time => (oids::TIME, -1),
        L::TimeTz => (oids::TIMETZ, -1),
        L::Timestamp => (oids::TIMESTAMP, -1),
        L::TimestampTz => (oids::TIMESTAMPTZ, -1),
        L::Interval => (oids::INTERVAL, -1),
        L::Json => (oids::JSON, -1),
        L::Jsonb => (oids::JSONB, -1),
        L::Struct(_) => (oids::RECORD, -1),
        _ => (oids::TEXT, -1),
    };
    PgType { oid, typmod }
}

/// Whether an encoder can send the values of a brew type as the PostgreSQL type `oid`, which is
/// what a type that a declaration or a cast wrote has to meet before `RowDescription` names it.
pub fn encodable(logical: &LogicalType, oid: Oid) -> bool {
    Kind::of(logical, oid).is_some()
}

impl Kind {
    fn of(logical: &LogicalType, oid: Oid) -> Option<Kind> {
        use LogicalType as L;
        let int = |widths: &[&LogicalType]| widths.contains(&logical);
        if *logical == L::Null {
            return Some(Kind::Null);
        }
        let kind = match oid {
            oids::BOOL if *logical == L::Boolean => Kind::Bool,
            oids::CHAR if *logical == L::UTinyInt => Kind::Char,
            oids::INT2 if int(&[&L::TinyInt, &L::UTinyInt, &L::SmallInt]) => Kind::Int2,
            oids::INT4
                if int(&[&L::TinyInt, &L::UTinyInt, &L::SmallInt, &L::USmallInt, &L::Integer]) =>
            {
                Kind::Int4
            }
            oids::INT8
                if int(&[
                    &L::TinyInt,
                    &L::UTinyInt,
                    &L::SmallInt,
                    &L::USmallInt,
                    &L::Integer,
                    &L::UInteger,
                    &L::BigInt,
                ]) =>
            {
                Kind::Int8
            }
            oids::OID if *logical == L::UInteger => Kind::Oid,
            oid if *logical == L::UInteger && RegKind::from_oid(oid).is_some() => {
                Kind::Reg(RegKind::from_oid(oid)?)
            }
            oids::FLOAT4 if *logical == L::Float => Kind::Float4,
            oids::FLOAT8 if *logical == L::Double => Kind::Float8,
            oids::NUMERIC => match *logical {
                L::Decimal { scale, .. } => Kind::Decimal(u32::from(scale)),
                L::Numeric => Kind::Numeric,
                L::UBigInt | L::HugeInt | L::UHugeInt => Kind::Display,
                _ => return None,
            },
            oids::TEXT | oids::VARCHAR | oids::BPCHAR | oids::NAME | oids::UNKNOWN | oids::VOID
                if *logical == L::Varchar =>
            {
                Kind::Text
            }
            oids::JSON if matches!(logical, L::Json | L::Varchar) => Kind::Text,
            oids::XML if *logical == L::Varchar => Kind::Text,
            oids::JSONB if *logical == L::Jsonb => Kind::Jsonb,
            oids::BYTEA if *logical == L::Blob => Kind::Bytea,
            oids::DATE if *logical == L::Date => Kind::Date,
            oids::TIME if *logical == L::Time => Kind::Time,
            oids::TIMETZ if *logical == L::TimeTz => Kind::TimeTz,
            oids::TIMESTAMP if *logical == L::Timestamp => Kind::Timestamp,
            oids::TIMESTAMPTZ if *logical == L::TimestampTz => Kind::TimestampTz,
            oids::INTERVAL if *logical == L::Interval => Kind::Interval,
            oids::UUID if *logical == L::Uuid => Kind::Uuid,
            oids::RECORD if matches!(logical, L::Struct(_)) => Kind::Record,
            oids::INT2VECTOR | oids::OIDVECTOR if element_of(logical, oid).is_some() => {
                Kind::Vector
            }
            oid if element_of(logical, oid).is_some() => Kind::Array,
            oids::TEXT if pg_type(logical).oid == oids::TEXT => Kind::Display,
            _ => return None,
        };
        Some(kind)
    }
}

fn element_of(logical: &LogicalType, oid: Oid) -> Option<(Oid, Kind, &LogicalType)> {
    let (LogicalType::List(element) | LogicalType::Array(element, _)) = logical else {
        return None;
    };
    let elem = match oid {
        oids::INT2VECTOR => oids::INT2,
        oids::OIDVECTOR => oids::OID,
        _ => TypeInfo::get(oid).filter(|info| info.is_array())?.elem,
    };
    let kind = Kind::of(element, elem)?;
    (!matches!(kind, Kind::Array | Kind::Vector)).then_some((elem, kind, element.as_ref()))
}

/// Formats one [`Value`] of type `logical` using PostgreSQL's text output function for `oid`.
/// Returns `Ok(None)` for `Value::Null`.
pub fn text_value(
    value: &Value,
    logical: &LogicalType,
    oid: Oid,
    settings: &OutputSettings<'_>,
) -> Result<Option<String>, TypeError> {
    let kind = Kind::of(logical, oid).ok_or_else(|| {
        TypeError::new(
            SqlState::FEATURE_NOT_SUPPORTED,
            format!("cannot send a value of type {logical} as type {}", format_type(oid)),
        )
    })?;
    if value.is_null() || kind == Kind::Null {
        return Ok(None);
    }
    let mut out = Vec::new();
    write_text_value(value, logical, oid, kind, settings, &mut out)?;
    Ok(Some(String::from_utf8_lossy(&out).into_owned()))
}

fn write_text_value(
    value: &Value,
    logical: &LogicalType,
    oid: Oid,
    kind: Kind,
    settings: &OutputSettings<'_>,
    out: &mut Vec<u8>,
) -> Result<(), TypeError> {
    let wrong = || {
        TypeError::new(
            SqlState::INTERNAL_ERROR,
            format!("the value of a column of {kind:?} has another type"),
        )
    };
    match kind {
        Kind::Null => {}
        Kind::Display => out.extend_from_slice(value.to_string().as_bytes()),
        Kind::Bool => match value {
            Value::Boolean(v) => bool_out(*v, out),
            _ => return Err(wrong()),
        },
        Kind::Char => match value {
            Value::UTinyInt(v) => char_out(*v, out),
            _ => return Err(wrong()),
        },
        Kind::Int2 | Kind::Int4 | Kind::Int8 => {
            let n = match value {
                Value::TinyInt(v) => i64::from(*v),
                Value::UTinyInt(v) => i64::from(*v),
                Value::SmallInt(v) => i64::from(*v),
                Value::USmallInt(v) => i64::from(*v),
                Value::Integer(v) => i64::from(*v),
                Value::UInteger(v) => i64::from(*v),
                Value::BigInt(v) => *v,
                Value::HugeInt(v) => *v as i64,
                _ => return Err(wrong()),
            };
            int_out(n, out);
        }
        Kind::Oid => match value {
            Value::UInteger(v) => u64_out(u64::from(*v), out),
            _ => return Err(wrong()),
        },
        Kind::Reg(reg_kind) => match value {
            Value::UInteger(v) => reg_out(reg_kind, *v, out),
            _ => return Err(wrong()),
        },
        Kind::Float4 => match value {
            Value::Float(v) => float4_out(*v, settings.extra_float_digits, out),
            _ => return Err(wrong()),
        },
        Kind::Float8 => match value {
            Value::Double(v) => float8_out(*v, settings.extra_float_digits, out),
            _ => return Err(wrong()),
        },
        Kind::Decimal(scale) => match value {
            Value::Decimal { unscaled, .. } => decimal_out(*unscaled, scale, out),
            _ => return Err(wrong()),
        },
        Kind::Numeric => match value {
            Value::Numeric(bytes) => numeric_out(&Numeric::from_bytes(bytes), out),
            _ => return Err(wrong()),
        },
        Kind::Text | Kind::Jsonb => match value {
            Value::Varchar(s) => out.extend_from_slice(s.as_bytes()),
            _ => return Err(wrong()),
        },
        Kind::Bytea => match value {
            Value::Blob(bytes) => bytea_out(bytes, settings.bytea_output, out),
            _ => return Err(wrong()),
        },
        Kind::Date => match value {
            Value::Date(days) => {
                let date = date_from_unix(*days)?;
                date_out(date, settings.date_format, out);
            }
            _ => return Err(wrong()),
        },
        Kind::Time => match value {
            Value::Time(us) => time_out(*us, out),
            _ => return Err(wrong()),
        },
        Kind::TimeTz => match value {
            Value::TimeTz(key) => timetz_out(time_tz::micros(*key), -time_tz::offset(*key), out),
            _ => return Err(wrong()),
        },
        Kind::Timestamp => match value {
            Value::Timestamp(us) => {
                let ts = timestamp_from_unix(*us)?;
                timestamp_out(ts, settings.date_format, out)?;
            }
            _ => return Err(wrong()),
        },
        Kind::TimestampTz => match value {
            Value::TimestampTz(us) => {
                let ts = timestamp_from_unix(*us)?;
                timestamptz_out(ts, settings.date_format, settings.time_zone, out)?;
            }
            _ => return Err(wrong()),
        },
        Kind::Interval => match value {
            Value::Interval { months, days, micros } => {
                let iv = Interval { time: *micros, day: *days, month: *months };
                interval_out(&iv, settings.interval_style, out);
            }
            _ => return Err(wrong()),
        },
        Kind::Uuid => match value {
            Value::Uuid(bits) => {
                let bytes = uuid::to_bytes(*bits);
                uuid_out(&bytes, out);
            }
            _ => return Err(wrong()),
        },
        Kind::Array | Kind::Vector => {
            let Some((elem_oid, elem_kind, elem_logical)) = element_of(logical, oid) else {
                return Err(wrong());
            };
            let Value::List { values: elems, .. } = value else {
                return Err(wrong());
            };
            let delim = TypeInfo::get(elem_oid).map_or(b',', |info| info.delim);
            let mut rendered: Vec<Option<Vec<u8>>> = Vec::with_capacity(elems.len());
            for elem in elems {
                if elem.is_null() || elem_kind == Kind::Null {
                    rendered.push(None);
                } else {
                    let mut buf = Vec::new();
                    write_text_value(elem, elem_logical, elem_oid, elem_kind, settings, &mut buf)?;
                    rendered.push(Some(buf));
                }
            }
            let refs: Vec<Option<&[u8]>> = rendered.iter().map(|b| b.as_deref()).collect();
            let mut array = Array::one(refs);
            if kind == Kind::Vector {
                if array.values.iter().any(Option::is_none) {
                    return Err(TypeError::new(
                        SqlState::NULL_VALUE_NOT_ALLOWED,
                        "array must not contain nulls".to_owned(),
                    ));
                }
                let len = i32::try_from(array.values.len()).map_err(|_| wrong())?;
                array.dims = vec![ArrayDim { len, lower: 0 }];
                for (at, value) in array.values.iter().flatten().enumerate() {
                    if at > 0 {
                        out.push(b' ');
                    }
                    out.extend_from_slice(value);
                }
            } else {
                array_out(&array, delim, out, |bytes, out| out.extend_from_slice(bytes));
            }
        }
        Kind::Record => {
            let LogicalType::Struct(fields) = logical else {
                return Err(wrong());
            };
            let Value::Struct(values) = value else {
                return Err(wrong());
            };
            if values.len() != fields.len() {
                return Err(wrong());
            }
            out.push(b'(');
            for (at, (field, (_, field_val))) in fields.iter().zip(values.iter()).enumerate() {
                if at > 0 {
                    out.push(b',');
                }
                let field_oid = pg_type(&field.ty).oid;
                let field_kind = Kind::of(&field.ty, field_oid).ok_or_else(|| {
                    TypeError::new(
                        SqlState::FEATURE_NOT_SUPPORTED,
                        format!(
                            "cannot send a value of type {} as type {}",
                            field.ty,
                            format_type(field_oid)
                        ),
                    )
                })?;
                if !field_val.is_null() && field_kind != Kind::Null {
                    let mut buf = Vec::new();
                    write_text_value(
                        field_val, &field.ty, field_oid, field_kind, settings, &mut buf,
                    )?;
                    record_field_out(&buf, out);
                }
            }
            out.push(b')');
        }
    }
    Ok(())
}

/// The text of one field of a record, in double quotes when it is empty or has a quote, a
/// backslash, a parenthesis, a comma or a space, with each quote and backslash doubled.
pub fn record_field_out(text: &[u8], out: &mut Vec<u8>) {
    let quote = text.is_empty()
        || text.iter().any(|&b| {
            // `isspace` of C also takes the vertical tab, which `is_ascii_whitespace` does not.
            matches!(b, b'"' | b'\\' | b'(' | b')' | b',' | 0x0b) || b.is_ascii_whitespace()
        });
    if !quote {
        out.extend_from_slice(text);
        return;
    }
    out.push(b'"');
    for &b in text {
        if b == b'"' || b == b'\\' {
            out.push(b);
        }
        out.push(b);
    }
    out.push(b'"');
}

/// The text output of an OID alias type. A `regtype` of a built-in type is its name, as
/// `format_type` gives it. Every other value is the number until the catalog has the names.
pub fn reg_out(kind: RegKind, oid: Oid, out: &mut Vec<u8>) {
    if kind == RegKind::Type && oid != 0 && TypeInfo::get(oid).is_some() {
        out.extend_from_slice(format_type(oid).as_bytes());
    } else {
        reg_out_oid(kind, oid, out);
    }
}

/// A `char(n)` value padded with spaces to n characters. A longer value goes out as it is.
pub fn bpchar_out(bytes: &[u8], n: usize, out: &mut Vec<u8>) {
    out.extend_from_slice(bytes);
    // Most values are ASCII, and then the byte length is the character count.
    let chars = match bytes.is_ascii() {
        true => bytes.len(),
        false => bytes.iter().filter(|&&b| (b as i8) >= -0x40).count(),
    };
    out.resize(out.len() + n.saturating_sub(chars), b' ');
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::datetime::{DateStyle, FixedZone};

    fn settings(zone: &FixedZone) -> OutputSettings<'_> {
        OutputSettings {
            date_format: DateFormat {
                style: DateStyle::Postgres,
                order: DateFormat::ISO_MDY.order,
            },
            interval_style: IntervalStyle::Postgres,
            extra_float_digits: 1,
            bytea_output: ByteaOutput::Escape,
            time_zone: zone,
        }
    }

    #[test]
    fn text_value_formats_scalars_arrays_and_records() {
        let zone = FixedZone::utc();
        let s = settings(&zone);
        assert_eq!(
            text_value(&Value::Double(f64::NAN), &LogicalType::Double, oids::FLOAT8, &s).unwrap(),
            Some("NaN".to_owned())
        );
        assert_eq!(text_value(&Value::Null, &LogicalType::Double, oids::FLOAT8, &s).unwrap(), None);
        let list_ty = LogicalType::List(Box::new(LogicalType::Varchar));
        let list_val = Value::List {
            element: LogicalType::Varchar,
            values: vec![Value::Varchar("a,b".to_owned()), Value::Null],
        };
        assert_eq!(
            text_value(&list_val, &list_ty, oids::TEXT_ARRAY, &s).unwrap(),
            Some("{\"a,b\",NULL}".to_owned())
        );
        let rec_ty = LogicalType::Struct(vec![
            brew_common::Field::new("a", LogicalType::Integer),
            brew_common::Field::new("b", LogicalType::Varchar),
        ]);
        let rec_val = Value::Struct(vec![
            ("a".to_owned(), Value::Integer(7)),
            ("b".to_owned(), Value::Varchar("a, b".to_owned())),
        ]);
        assert_eq!(
            text_value(&rec_val, &rec_ty, oids::RECORD, &s).unwrap(),
            Some("(7,\"a, b\")".to_owned())
        );
    }
}
