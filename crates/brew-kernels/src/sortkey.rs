//! Legacy SQL sort-key adapters over the shared typed encoders.

use brew_common::{Error, LogicalType, Result, Value};
use brew_functions_common::sortkey::{Order, encode, payload, typed_payload as scalar};

pub use brew_functions_common::sortkey::fixed_width;

/// `index_key(path, name, key, ...)`, the key the pin's ART index holds a row under.
///
/// The binder has found the index, cast each key to the type of its column and put the types last
/// the way it does for a sort key, and passes the keys alone. A key is the bytes of each value one
/// after another the way a sort key writes them, with no validity byte and nothing flipped, and a
/// string is escaped and ended like a blob. A null anywhere makes the whole key null.
pub(crate) fn index_key(args: &[Value]) -> Result<Value> {
    let Some((Value::List { element: LogicalType::Struct(types), .. }, keys)) = args.split_last()
    else {
        return Err(Error::internal("index_key takes the types of its keys last"));
    };
    let mut out = Vec::new();
    for (key, field) in keys.iter().zip(types) {
        match (&field.ty, key) {
            _ if key.is_null() => return Ok(Value::Null),
            (LogicalType::Enum(_), _) => scalar(key, &field.ty, &mut out),
            (_, Value::Varchar(text)) => payload(&Value::Blob(text.as_bytes().to_vec()), &mut out),
            _ => scalar(key, &field.ty, &mut out),
        }
    }
    Ok(Value::Blob(out))
}

pub(crate) fn create(args: &[Value], returns: &LogicalType) -> Result<Value> {
    let Some((Value::List { element: LogicalType::Struct(types), .. }, pairs)) = args.split_last()
    else {
        return Err(Error::internal("create_sort_key takes the types of its keys last"));
    };
    let mut out = Vec::new();
    for (pair, field) in pairs.chunks_exact(2).zip(types) {
        let Value::Varchar(modifier) = &pair[1] else {
            return Err(Error::internal("create_sort_key takes its modifiers as text"));
        };
        let order = Order::new(modifier.starts_with("DESC"), modifier.ends_with("FIRST"));
        encode(&pair[0], &field.ty, order, &mut out);
    }
    if *returns == LogicalType::BigInt {
        let mut word = [0; 8];
        let Some(head) = word.get_mut(..out.len()) else {
            return Err(Error::internal("create_sort_key has more than eight bytes for a BIGINT"));
        };
        head.copy_from_slice(&out);
        return Ok(Value::BigInt(i64::from_be_bytes(word)));
    }
    Ok(Value::Blob(out))
}
