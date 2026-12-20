//! Compact key-encoding primitives shared by in-memory key sets, point lookups, and sealed runs.

use brew_common::{LogicalType, Result, Value};
use brew_vector::Chunk;

/// What one row's key is: none for a key with a null in it, an integer, or the encoding written
/// into the caller's scratch buffer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Encoded {
    /// A key column held a null value.
    Null,
    /// A single `INTEGER` or `BIGINT` column value.
    Int(i64),
    /// Any other non-null key, written into the caller's scratch buffer.
    Bytes,
}

/// The key of one row over `columns`. The two integer types are the ones [`push`] writes as an
/// `i64` behind the same tag, so a key of one of them is the same key whichever set it lands in.
///
/// # Errors
///
/// If a key column is missing or a storage-backed key cannot be read.
#[inline]
pub fn encode_columns(
    chunk: &Chunk,
    columns: &[usize],
    row: usize,
    out: &mut Vec<u8>,
) -> Result<Encoded> {
    out.clear();
    if let &[column] = columns {
        let value = crate::external_text::try_value_at(chunk.column(column)?, row)?;
        return Ok(match value {
            Value::Integer(v) => Encoded::Int(i64::from(v)),
            Value::BigInt(v) => Encoded::Int(v),
            value if push(&value, out) => Encoded::Bytes,
            _ => Encoded::Null,
        });
    }
    for &column in columns {
        if !push(&crate::external_text::try_value_at(chunk.column(column)?, row)?, out) {
            return Ok(Encoded::Null);
        }
    }
    Ok(Encoded::Bytes)
}

/// The keys of every row of the chunk as one block, for a key of one `INTEGER` or `BIGINT` column
/// with no null in it, which is what a primary key on an `id` is. False for every other key, which
/// is encoded a row at a time with [`encode_columns`] instead. The block is the same keys
/// `encode_columns` gives, in the same order, with the row a key is from its place in the block.
///
/// # Errors
///
/// If `chunk` does not have the named column.
#[inline]
pub fn int_block_columns(chunk: &Chunk, columns: &[usize], out: &mut Vec<i64>) -> Result<bool> {
    let &[column] = columns else {
        return Ok(false);
    };
    let vector = chunk.column(column)?;
    if !matches!(vector.logical_type(), LogicalType::Integer | LogicalType::BigInt)
        || !vector.never_null()
    {
        return Ok(false);
    }
    Ok(vector.signed_block(out) && out.len() == chunk.len())
}

/// One column of a key onto the end of its encoding, or false for a null.
#[inline]
pub fn push(value: &Value, out: &mut Vec<u8>) -> bool {
    match value {
        Value::Null => return false,
        Value::Varchar(text) => {
            out.push(b's');
            out.extend_from_slice(&(text.len() as u64).to_le_bytes());
            out.extend_from_slice(text.as_bytes());
        }
        Value::Integer(v) => {
            out.push(b'i');
            out.extend_from_slice(&i64::from(*v).to_le_bytes());
        }
        Value::BigInt(v) => {
            out.push(b'i');
            out.extend_from_slice(&v.to_le_bytes());
        }
        // A float key is equal to itself whatever sign its zero has, which is what the pin's
        // comparison says too.
        Value::Double(0.0) | Value::Float(0.0) => out.extend_from_slice(b"d0"),
        other => {
            let text = format!("{other:?}");
            out.push(b'v');
            out.extend_from_slice(&(text.len() as u64).to_le_bytes());
            out.extend_from_slice(text.as_bytes());
        }
    }
    true
}
