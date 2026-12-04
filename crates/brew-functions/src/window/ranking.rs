//! Ranking arithmetic over positions selected by the backend.
use crate::window::kind::Ranking;
use brew_common::{Error, Result, SqlState, Value};
use brew_expr::function::WindowPosition;

#[inline]
pub fn counted_as(held: usize) -> Result<Value> {
    i64::try_from(held)
        .map(Value::BigInt)
        .map_err(|_| Error::internal("a partition longer than a BIGINT"))
}
/// Positions are one-based except for the partition length. peer_end is exclusive.
#[inline]
pub fn ranked(
    ranking: Ranking,
    position: WindowPosition,
    argument: Option<&Value>,
) -> Result<Value> {
    let WindowPosition { row_number, rank, dense_rank, peer_end, length } = position;
    Ok(match ranking {
        Ranking::RowNumber => counted_as(row_number)?,
        Ranking::Rank => counted_as(rank)?,
        Ranking::DenseRank => counted_as(dense_rank)?,
        Ranking::PercentRank => {
            Value::Double(if length <= 1 { 0.0 } else { (rank - 1) as f64 / (length - 1) as f64 })
        }
        Ranking::CumeDist => {
            Value::Double(if length == 0 { 0.0 } else { peer_end as f64 / length as f64 })
        }
        Ranking::Ntile => ntile(
            argument.ok_or_else(|| Error::internal("ntile has no bucket argument"))?,
            row_number - 1,
            length,
        )?,
    })
}

/// Which bucket of `buckets` the row at `at` falls in, numbered from one.
///
/// The buckets are as equal as they can be and the remainder goes to the front, which is upstream's
/// arrangement and the standard's: six rows in four buckets are two, two, one and one, and never
/// one, one, two and two. The count is read off the current row rather than once for the partition
/// because upstream reads it per row, so `ntile(i)` gives each row a cut of its own.
///
/// `place` is where the row is counted from, which is `at` unless the call ranks the rows of its
/// frame by keys of its own, and `total` is how many rows are being cut, which is none for an
/// empty frame and answers null then.
pub fn ntile(written: &Value, place: usize, total: usize) -> Result<Value> {
    if written.is_null() {
        return Ok(Value::Null);
    }
    let buckets = written
        .as_i64()
        .ok_or_else(|| Error::invalid_input("Argument for ntile must be a number"))?;
    if buckets <= 0 {
        return Err(Error::invalid_input("Argument for ntile must be greater than zero")
            .state(SqlState::INVALID_ARGUMENT_FOR_NTILE)
            .pg("argument of ntile must be greater than zero")
            .unplaced());
    }
    if total == 0 {
        return Ok(Value::Null);
    }
    let buckets = usize::try_from(buckets).unwrap_or(total).min(total.max(1));
    let each = total / buckets;
    let wide = total % buckets;
    // The first `wide` buckets hold one row more than the rest. A row inside that stretch divides
    // by the wider size and a row past it starts counting again from where the stretch ended.
    let bucket = if place < wide * (each + 1) {
        place / (each + 1)
    } else {
        wide + (place - wide * (each + 1)) / each.max(1)
    };
    let bucket = i64::try_from(bucket + 1).map_err(|_| Error::internal("too many buckets"))?;
    Ok(Value::BigInt(bucket))
}
