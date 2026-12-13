//! Type coercion shared by comparisons, set operations and multi-file schema inference.
use brew_common::{Field, LogicalType};

/// The type an equality between two types with nothing in common is forced to, which is the pin's
/// `ForceMaxLogicalType`: the one that ranks higher, and the left one when the two rank the same.
///
/// An order between two such types is refused, but an equality is cast and the cast decides. So
/// `1 = DATE '2020-01-01'` fails to cast the number to a date, and `TIME '12:00' = TIMETZ
/// '12:00:00+00'` reads the zoned time as a time and is true, while the same two the other way
/// round read the time in the session zone and are false in New York. All measured.
#[must_use]
pub fn forced_type(left: &LogicalType, right: &LogicalType) -> LogicalType {
    if rank(left) < rank(right) { right.clone() } else { left.clone() }
}

/// The pin's `GetLogicalTypeScore`, which is what [`forced_type`] picks by.
fn rank(ty: &LogicalType) -> u32 {
    use LogicalType::*;
    match ty {
        Null => 0,
        Boolean => 10,
        UTinyInt => 11,
        TinyInt => 12,
        USmallInt => 13,
        SmallInt => 14,
        UInteger => 15,
        Integer => 16,
        UBigInt => 17,
        BigInt => 18,
        UHugeInt => 19,
        HugeInt => 20,
        Decimal { .. } => 21,
        Float => 22,
        Double => 23,
        Time | TimeTz => 50,
        Date => 52,
        TimestampS => 53,
        TimestampMs => 54,
        Timestamp | TimestampTz => 55,
        TimestampNs => 56,
        Interval => 58,
        Varchar => 77,
        Enum(_) => 78,
        Bit => 100,
        Blob => 101,
        Uuid => 102,
        BigNum => 103,
        Struct(_) => 125,
        List(_) | Array(..) => 126,
        Map(..) => 127,
        Union(_) => 150,
        _ => 1000,
    }
}

/// The type two columns of a set operation are brought to, which is the pin's `ForceMaxLogicalType`.
///
/// Two types with a type in common meet there. Two without one are forced to the one the pin ranks
/// higher, or the left one when they rank the same, and a row of the other side then fails its
/// cast. So `SELECT 1 UNION ALL SELECT 'a'` is a `VARCHAR`, `SELECT 1 UNION ALL SELECT DATE
/// '2020-01-01'` is a `DATE` whose first row fails to cast, and a side with no rows or only nulls
/// never notices. Lists, maps and structs are forced child by child, an enum is forced as the
/// string it reads as and `JSON` is kept whatever the other side is, all of which was measured on
/// every pair of types the pin has a value of.
#[must_use]
pub fn forced(left: &LogicalType, right: &LogicalType) -> Option<LogicalType> {
    if let Some(met) = left.promote(right) {
        return Some(met);
    }
    Some(match (left, right) {
        (LogicalType::Json, _) | (_, LogicalType::Json) => LogicalType::Json,
        (LogicalType::Enum(_), other) => return forced(&LogicalType::Varchar, other),
        (other, LogicalType::Enum(_)) => return forced(other, &LogicalType::Varchar),
        (LogicalType::List(one), LogicalType::List(other)) => {
            LogicalType::list(forced(one, other)?)
        }
        (LogicalType::Array(one, size), LogicalType::Array(other, length)) => {
            LogicalType::array(forced(one, other)?, *size.max(length))
        }
        (LogicalType::Map(key, value), LogicalType::Map(other_key, other_value)) => {
            LogicalType::map(forced(key, other_key)?, forced(value, other_value)?)
        }
        (LogicalType::Struct(one), LogicalType::Struct(other)) => {
            forced_struct(one, other).map_or_else(|| left.clone(), LogicalType::Struct)
        }
        (LogicalType::Union(_) | LogicalType::AggregateState(_) | LogicalType::Type, _)
        | (_, LogicalType::Union(_) | LogicalType::AggregateState(_) | LogicalType::Type) => {
            return None;
        }
        _ => forced_type(left, right),
    })
}

/// Two structs forced to one, field by field, the way [`LogicalType::promote`] meets them.
///
/// Named structs are matched by name and keep every field either has. An unnamed struct is matched
/// by position and takes the other side's names, and when the two are not the same size there is
/// no answer, which leaves the left side's type for the right side to fail its cast to, in the
/// pin's words.
fn forced_struct(left: &[Field], right: &[Field]) -> Option<Vec<Field>> {
    if Field::unnamed(left) || Field::unnamed(right) {
        if left.len() != right.len() {
            return None;
        }
        let named = if Field::unnamed(left) { right } else { left };
        let mut fields = Vec::with_capacity(left.len());
        for ((one, other), name) in left.iter().zip(right).zip(named) {
            fields.push(Field::new(name.name.clone(), forced(&one.ty, &other.ty)?));
        }
        return Some(fields);
    }
    let mut fields = left.to_vec();
    for field in right {
        match fields.iter_mut().find(|one| one.name.eq_ignore_ascii_case(&field.name)) {
            Some(one) => one.ty = forced(&one.ty, &field.ty)?,
            None => fields.push(field.clone()),
        }
    }
    Some(fields)
}
