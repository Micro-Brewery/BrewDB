//! Typed sort/index byte encoding shared by function implementations and aggregates.
//! SQL names, modifier parsing and hidden argument lists belong to the calling function.

use brew_common::{LogicalType, PhysicalType, Value};

/// Where a key puts its nulls and whether its bytes are flipped.
#[derive(Debug, Clone, Copy)]
pub struct Order {
    descending: bool,
    null: u8,
    valid: u8,
}

impl Order {
    pub fn new(descending: bool, nulls_first: bool) -> Self {
        let (null, valid) = if nulls_first { (1, 2) } else { (2, 1) };
        Self { descending, null, valid }
    }

    /// The order of a value inside a nested one.
    fn inner(self) -> Self {
        Self::new(self.descending, self.descending)
    }

    /// The byte a list or an array ends in.
    fn end(self) -> u8 {
        if self.descending { 0xff } else { 0 }
    }
}

/// Append the typed value using explicit direction and null ordering.
pub fn encode(value: &Value, ty: &LogicalType, order: Order, out: &mut Vec<u8>) {
    let inner = order.inner();
    if value.is_null() {
        out.push(order.null);
        match ty {
            LogicalType::Struct(fields) => {
                for field in fields {
                    encode(&Value::Null, &field.ty, inner, out);
                }
            }
            LogicalType::Union(members) => {
                encode(&Value::Null, &LogicalType::UTinyInt, inner, out);
                for member in members {
                    encode(&Value::Null, &member.ty, inner, out);
                }
            }
            LogicalType::Array(element, size) => {
                for _ in 0..*size {
                    encode(&Value::Null, element, inner, out);
                }
                out.push(order.end());
            }
            _ => {}
        }
        return;
    }
    out.push(order.valid);
    match (ty, value) {
        (LogicalType::Struct(fields), Value::Struct(values)) => {
            for (field, (_, value)) in fields.iter().zip(values) {
                encode(value, &field.ty, inner, out);
            }
        }
        // A union is a struct of its tag and every member, with the members it does not hold null.
        (LogicalType::Union(members), Value::Union { tag, value, .. }) => {
            encode(&Value::UTinyInt(*tag), &LogicalType::UTinyInt, inner, out);
            for (at, member) in members.iter().enumerate() {
                let held = if at == usize::from(*tag) { &**value } else { &Value::Null };
                encode(held, &member.ty, inner, out);
            }
        }
        (
            LogicalType::List(element) | LogicalType::Array(element, _),
            Value::List { values, .. },
        ) => {
            for value in values {
                encode(value, element, inner, out);
            }
            out.push(order.end());
        }
        // A map is a list of two field structs, and an entry is never null.
        (LogicalType::Map(key, held), Value::Map { entries, .. }) => {
            for (one, value) in entries {
                out.push(inner.valid);
                encode(one, key, inner, out);
                encode(value, held, inner, out);
            }
            out.push(order.end());
        }
        _ => {
            let start = out.len();
            typed_payload(value, ty, out);
            if order.descending {
                for byte in &mut out[start..] {
                    *byte = !*byte;
                }
            }
        }
    }
}

/// The bytes of a value that is not nested and not null.
pub fn typed_payload(value: &Value, ty: &LogicalType, out: &mut Vec<u8>) {
    match (ty, value) {
        (LogicalType::Enum(labels), Value::Varchar(label)) => {
            let code = labels.iter().position(|one| one == label).unwrap_or_default();
            let width = ty.physical().size();
            out.extend_from_slice(&code.to_be_bytes()[size_of::<usize>() - width..]);
        }
        // The key a zoned time is held in is not the pin's bits, and a sort key is.
        (_, Value::TimeTz(key)) => {
            payload(&Value::BigInt(brew_common::time_tz::bits(*key)), out);
        }
        _ => payload(value, out),
    }
}

/// How many bytes a key of this type always takes, its validity byte included, or `None` when
/// that depends on the value. The pin answers with a BIGINT when every key has one and they come
/// to no more than eight.
#[must_use]
pub fn fixed_width(ty: &LogicalType) -> Option<usize> {
    match ty.physical() {
        PhysicalType::Varlen | PhysicalType::List | PhysicalType::Array | PhysicalType::Struct => {
            None
        }
        // The pin stores a null of no type as an INTEGER.
        PhysicalType::Empty => Some(5),
        physical => Some(physical.size() + 1),
    }
}

const VALID: u8 = 1;
const NULL: u8 = 2;
/// The pin's ascending sort key of a value with nulls last, as `create_sort_key` builds it.
pub fn sort_key(value: &Value, out: &mut Vec<u8>) {
    if value.is_null() {
        out.push(NULL);
        return;
    }
    out.push(VALID);
    match value {
        Value::List { values, .. } => {
            for value in values {
                sort_key(value, out);
            }
            out.push(0);
        }
        Value::Map { entries, .. } => {
            for (key, value) in entries {
                out.push(VALID);
                sort_key(key, out);
                sort_key(value, out);
            }
            out.push(0);
        }
        Value::Struct(fields) => {
            for (_, value) in fields {
                sort_key(value, out);
            }
        }
        _ => payload(value, out),
    }
}

/// The bytes the pin's `create_sort_key` writes for a value that is not nested, after its validity
/// byte and before any are flipped for a descending key.
pub fn payload(value: &Value, out: &mut Vec<u8>) {
    match value {
        Value::Boolean(v) => out.push(u8::from(*v)),
        Value::TinyInt(v) => signed(i64::from(*v), 1, out),
        Value::SmallInt(v) => signed(i64::from(*v), 2, out),
        Value::Integer(v) | Value::Date(v) => signed(i64::from(*v), 4, out),
        Value::BigInt(v)
        | Value::Time(v)
        | Value::Timestamp(v)
        | Value::TimestampTz(v)
        | Value::TimestampS(v)
        | Value::TimestampMs(v)
        | Value::TimestampNs(v)
        | Value::TimeNs(v)
        | Value::TimestampTzNs(v) => signed(*v, 8, out),
        #[expect(clippy::cast_sign_loss, reason = "the pin keeps a zoned time in 64 bits")]
        Value::TimeTz(v) => out.extend_from_slice(&(*v as u64).to_be_bytes()),
        Value::UTinyInt(v) => out.push(*v),
        Value::USmallInt(v) => out.extend_from_slice(&v.to_be_bytes()),
        Value::UInteger(v) => out.extend_from_slice(&v.to_be_bytes()),
        Value::UBigInt(v) => out.extend_from_slice(&v.to_be_bytes()),
        Value::HugeInt(v) | Value::Uuid(v) => huge(*v, out),
        Value::UHugeInt(v) => out.extend_from_slice(&v.to_be_bytes()),
        Value::Float(v) => out.extend_from_slice(&float_bits(*v).to_be_bytes()),
        Value::Double(v) => out.extend_from_slice(&double_bits(*v).to_be_bytes()),
        #[expect(clippy::cast_possible_truncation, reason = "the width says it fits")]
        Value::Decimal { unscaled, width, .. } => match width {
            0..=4 => signed(*unscaled as i64, 2, out),
            5..=9 => signed(*unscaled as i64, 4, out),
            10..=18 => signed(*unscaled as i64, 8, out),
            _ => huge(*unscaled, out),
        },
        Value::Interval { months, days, micros } => {
            signed(i64::from(*months), 4, out);
            signed(i64::from(*days), 4, out);
            signed(*micros, 8, out);
        }
        Value::Varchar(text) => {
            out.extend(text.bytes().map(|byte| byte.wrapping_add(1)));
            out.push(0);
        }
        // A variant sorts by the pin's comparator key, escaped the way a blob is.
        Value::Variant(held) => {
            for byte in brew_common::variant::sort_key_of(held) {
                if byte <= 1 {
                    out.push(1);
                }
                out.push(byte);
            }
            out.push(0);
        }
        Value::Blob(data) | Value::Bit(data) | Value::BigNum(data) | Value::Numeric(data) => {
            let data = match value {
                Value::Numeric(data) => brew_common::numeric::key(data),
                _ => data,
            };
            for &byte in data {
                if byte <= 1 {
                    out.push(1);
                }
                out.push(byte);
            }
            out.push(0);
        }
        other => {
            out.extend_from_slice(other.to_string().as_bytes());
            out.push(0);
        }
    }
}

/// The low `width` bytes of a signed number, big end first, with the sign bit flipped.
#[expect(clippy::cast_sign_loss, reason = "only the bits are written")]
pub fn signed(n: i64, width: usize, out: &mut Vec<u8>) {
    let bits = (n as u64).to_be_bytes();
    let bytes = &bits[8 - width..];
    out.push(bytes[0] ^ 0x80);
    out.extend_from_slice(&bytes[1..]);
}

#[expect(clippy::cast_possible_truncation, reason = "the two halves are taken apart on purpose")]
pub fn huge(n: i128, out: &mut Vec<u8>) {
    signed((n >> 64) as i64, 8, out);
    out.extend_from_slice(&(n as u64).to_be_bytes());
}

/// The pin's `Radix::EncodeDouble`.
pub fn double_bits(x: f64) -> u64 {
    if x == 0.0 {
        return 1 << 63;
    }
    if x.is_nan() {
        return u64::MAX;
    }
    if x > f64::MAX {
        return u64::MAX - 1;
    }
    if x < -f64::MAX {
        return 0;
    }
    let bits = x.to_bits();
    if bits < 1 << 63 { bits + (1 << 63) } else { !bits }
}

/// The pin's `Radix::EncodeFloat`.
pub fn float_bits(x: f32) -> u32 {
    if x == 0.0 {
        return 1 << 31;
    }
    if x.is_nan() {
        return u32::MAX;
    }
    if x > f32::MAX {
        return u32::MAX - 1;
    }
    if x < -f32::MAX {
        return 0;
    }
    let bits = x.to_bits();
    if bits & (1 << 31) == 0 { bits | (1 << 31) } else { !bits }
}
