//! The pin's hash of a value, which `hash()` answers and `approx_count_distinct` counts with.
//!
//! A whole number goes through the 64 bit finalizer the pin calls `MurmurHash64`, after widening
//! the way the pin's `static_cast` does, so a `TINYINT` of -1 and an `INTEGER` of -1 hash the same
//! and a `BIGINT` of -1 does not. Strings, blobs and bit strings hash their bytes eight at a time. A
//! struct hashes its first field and folds each of the others in, and a list hashes its first
//! element and folds each of the others in, so the nesting does not show: `[[1, 2], [3]]` hashes
//! the same as `[1, 2, 3]`, and `hash(1, [2, 3])` the same again, which is the pin's answer too.

use brew_common::Value;

/// What the pin hashes a null to.
pub const NULL_HASH: u64 = 0xbf58_476d_1ce4_e5b9;

const MULTIPLIER: u64 = 0xd6e8_feb8_6659_fd93;

/// The pin's `MurmurHash64`, which is the finalizer and not the whole of MurmurHash.
const fn murmur(mut x: u64) -> u64 {
    x ^= x >> 32;
    x = x.wrapping_mul(MULTIPLIER);
    x ^= x >> 32;
    x = x.wrapping_mul(MULTIPLIER);
    x ^ (x >> 32)
}

/// A value narrower than 64 bits, widened to 32 bits with its sign and then to 64 without.
#[expect(clippy::cast_sign_loss, reason = "the pin casts the signed value to uint32_t")]
const fn narrow(value: i32) -> u64 {
    murmur(value as u32 as u64)
}

#[expect(clippy::cast_sign_loss, reason = "the pin hashes the bits of the signed value")]
const fn wide(value: i64) -> u64 {
    murmur(value as u64)
}

#[expect(clippy::cast_possible_truncation, reason = "the two halves are taken apart on purpose")]
#[expect(clippy::cast_sign_loss, reason = "the pin hashes the bits of the signed value")]
const fn huge(value: i128) -> u64 {
    murmur(value as u64) ^ murmur((value >> 64) as u64)
}

/// The pin's hash of some bytes.
pub fn bytes(data: &[u8]) -> u64 {
    let mut h = 0xe17a_1465_u64 ^ (data.len() as u64).wrapping_mul(0xc6a4_a793_5bd1_e995);
    let mut blocks = data.chunks_exact(8);
    for block in &mut blocks {
        let word = u64::from_le_bytes(block.try_into().unwrap_or_default());
        h = (h ^ word).wrapping_mul(MULTIPLIER);
    }
    let rest = blocks.remainder();
    if !rest.is_empty() {
        let mut word = [0; 8];
        word[..rest.len()].copy_from_slice(rest);
        h = (h ^ u64::from_le_bytes(word)).wrapping_mul(MULTIPLIER);
    }
    murmur(h)
}

/// How the pin puts a hash into the one before it.
const fn combine(left: u64, right: u64) -> u64 {
    let left = (left ^ (left >> 32)).wrapping_mul(MULTIPLIER);
    left ^ right
}

/// The hash of one value, which is the hash of the first argument of `hash()`.
pub fn hash(value: &Value) -> u64 {
    match value {
        Value::Null => NULL_HASH,
        Value::Boolean(v) => narrow(i32::from(*v)),
        Value::TinyInt(v) => narrow(i32::from(*v)),
        Value::SmallInt(v) => narrow(i32::from(*v)),
        Value::Integer(v) | Value::Date(v) => narrow(*v),
        Value::UTinyInt(v) => murmur(u64::from(*v)),
        Value::USmallInt(v) => murmur(u64::from(*v)),
        Value::UInteger(v) => murmur(u64::from(*v)),
        // A zoned time is held as the pin's sort key and hashed as the pin's own bits.
        Value::TimeTz(key) => wide(brew_common::time_tz::bits(*key)),
        Value::BigInt(v)
        | Value::Time(v)
        | Value::Timestamp(v)
        | Value::TimestampTz(v)
        | Value::TimestampS(v)
        | Value::TimestampMs(v)
        | Value::TimestampNs(v)
        | Value::TimeNs(v)
        | Value::TimestampTzNs(v) => wide(*v),
        Value::UBigInt(v) => murmur(*v),
        Value::HugeInt(v) | Value::Uuid(v) => huge(*v),
        #[expect(clippy::cast_possible_wrap, reason = "only the bits are hashed")]
        Value::UHugeInt(v) => huge(*v as i128),
        Value::Float(v) => murmur(u64::from(float_bits(*v))),
        Value::Double(v) => murmur(double_bits(*v)),
        Value::Decimal { unscaled, width, .. } => match width {
            #[expect(clippy::cast_possible_truncation, reason = "the width says it fits")]
            0..=9 => narrow(*unscaled as i32),
            #[expect(clippy::cast_possible_truncation, reason = "the width says it fits")]
            10..=18 => wide(*unscaled as i64),
            _ => huge(*unscaled),
        },
        Value::Varchar(text) => bytes(text.as_bytes()),
        Value::Blob(data) | Value::Bit(data) | Value::BigNum(data) | Value::Variant(data) => {
            bytes(data)
        }
        Value::Numeric(data) => bytes(brew_common::numeric::key(data)),
        Value::Interval { months, days, micros } => {
            let (months, days, micros) = normalized(*months, *days, *micros);
            wide(days) ^ wide(months) ^ wide(micros)
        }
        Value::Struct(fields) => {
            let mut values = fields.iter().map(|(_, value)| value);
            let first = values.next().map_or(0x9e37_79b9_7f4a_7c15, hash);
            values.fold(first, fold)
        }
        Value::List { values, .. } => {
            let Some((first, rest)) = values.split_first() else { return NULL_HASH };
            rest.iter().fold(hash(first), |h, value| combine(h, hash(value)))
        }
        Value::Map { entries, .. } => {
            let Some(((key, value), rest)) = entries.split_first() else { return NULL_HASH };
            let entry = |key: &Value, value: &Value| fold(hash(key), value);
            rest.iter().fold(entry(key, value), |h, (key, value)| combine(h, entry(key, value)))
        }
        // A value of a kind added after these hashes its text, which keeps equal values equal.
        other => bytes(other.to_string().as_bytes()),
    }
}

/// Folds another value into a hash, which is how `hash()` takes its second argument on and how a
/// struct takes its second field on.
///
/// A struct folds each field in and a list each element, rather than folding in a hash of the
/// whole, and an empty list leaves the hash as it was.
pub fn fold(h: u64, value: &Value) -> u64 {
    match value {
        Value::Struct(fields) => fields.iter().fold(h, |h, (_, value)| fold(h, value)),
        Value::List { values, .. } => values.iter().fold(h, |h, value| combine(h, hash(value))),
        Value::Map { entries, .. } => {
            entries.iter().fold(h, |h, (key, value)| combine(h, fold(hash(key), value)))
        }
        other => combine(h, hash(other)),
    }
}

/// The hash `hash(a, b, ...)` answers.
pub fn hash_all(values: &[Value]) -> u64 {
    let Some((first, rest)) = values.split_first() else { return NULL_HASH };
    rest.iter().fold(hash(first), fold)
}

/// The bits of a float, with negative zero made zero and every NaN one NaN, since values that are
/// equal have to hash equal.
fn float_bits(v: f32) -> u32 {
    if v == 0.0 {
        0
    } else if v.is_nan() {
        f32::NAN.to_bits()
    } else {
        v.to_bits()
    }
}

fn double_bits(v: f64) -> u64 {
    if v == 0.0 {
        0
    } else if v.is_nan() {
        f64::NAN.to_bits()
    } else {
        v.to_bits()
    }
}

/// An interval with its microseconds carried into days and its days into 30 day months, with
/// remainders that are never negative, which is the pin's `Normalize`.
fn normalized(months: i32, days: i32, micros: i64) -> (i64, i64, i64) {
    const MICROS_PER_DAY: i64 = 86_400_000_000;
    let days = i64::from(days) + micros.div_euclid(MICROS_PER_DAY);
    let micros = micros.rem_euclid(MICROS_PER_DAY);
    let months = i64::from(months) + days.div_euclid(30);
    (months, days.rem_euclid(30), micros)
}

/// `normalized_interval`, which is `normalized` put back into the three fields. A count of months
/// or days too big for its field keeps the most it can hold and hands the rest down to the next
/// field, and that one saturates, which is the pin's `Borrow`.
pub fn normalized_interval(months: i32, days: i32, micros: i64) -> Value {
    const MICROS_PER_DAY: i64 = 86_400_000_000;
    fn borrow(most: i64, least: &mut i64, scale: i64) -> i32 {
        let Ok(kept) = i32::try_from(most) else {
            let kept = if most > 0 { i32::MAX } else { i32::MIN };
            let rest = most - i64::from(kept);
            let room = i64::MAX / scale - 1;
            *least = if rest > room {
                i64::MAX
            } else if rest < -room {
                i64::MIN
            } else {
                least.saturating_add(rest * scale)
            };
            return kept;
        };
        kept
    }
    let (months, mut days, mut micros) = normalized(months, days, micros);
    let months = borrow(months, &mut days, 30);
    let days = borrow(days, &mut micros, MICROS_PER_DAY);
    Value::Interval { months, days, micros }
}
