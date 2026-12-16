//! Legacy LIMIT execution; migrated to its physical operator in R20E.
use brew_common::{Result, Session, Value};
use brew_expr::{ExpressionExecutor, ExpressionState};
use brew_functions::common::row_count;
use brew_pipeline::Progress;
use brew_pipeline::Stream;
use brew_vector::{Chunk, Selection};

/// Skips `offset` rows and then emits at most `count` of them.
///
/// The offset is consumed a row at a time rather than a chunk at a time, because an offset that
/// falls in the middle of a chunk is the ordinary case and rounding it to a chunk boundary is a
/// wrong answer. The chunk that reaches the count comes back with [`Progress::Done`] on it, which
/// is how `LIMIT 10` over a large table stops the scan instead of reading rows in order to throw
/// them away.
///
/// Either end can be a number the query did not write out, which is what `LIMIT (SELECT 3)` and
/// `LIMIT RANDOM() * 10` are. Those arrive as an expression over the input, because the binder put
/// the value in a column of every row, and the number is read off the first chunk and kept for the
/// rest of the query. Read once and not per chunk: a volatile call would otherwise answer a
/// different limit every chunk, and the pin reads it once too.
///
/// `FETCH FIRST n ROWS WITH TIES` is the same operator with the sort keys to compare on. Once the
/// count is reached it keeps reading, and it keeps every row whose keys are equal to those of the
/// last row the count took, which is `LIMIT_WINDOWEND_TIES` in `nodeLimit.c`. The input is sorted
/// on those keys, so the first row that differs ends the answer.
#[derive(Debug)]
pub(crate) struct LimitStream {
    count: Edge,
    offset: Edge,
    /// The keys of the `ORDER BY` for `WITH TIES`, and `None` for any other limit. No keys at all
    /// is an `ORDER BY` of constants, where every row ties.
    ties: Option<ExpressionExecutor>,
    /// A negative end gives the error of PostgreSQL.
    postgres: bool,
}

/// One end of a limit while the query runs.
#[derive(Debug)]
pub(crate) enum Edge {
    /// Every row, which is only ever a count.
    All,
    /// A number the binder worked out.
    Rows(u64),
    /// An expression over the input, holding the number in every row.
    Read(Box<ExpressionExecutor>),
}

/// How much of the limit one instance has used up, and what the limit turned out to be.
#[derive(Debug, Default)]
pub(crate) struct Taken {
    skipped: u64,
    emitted: u64,
    /// The count and the offset, once the first chunk has been looked at. `None` until then.
    settled: Option<(Option<u64>, u64)>,
    /// Working space for whichever ends are read off the rows. Empty for the ends that are not.
    counting: ExpressionState,
    skipping: ExpressionState,
    /// Working space for the keys of `WITH TIES`, and the keys of the last row the count took once
    /// it has taken it.
    tying: ExpressionState,
    last: Option<Vec<Value>>,
}

impl LimitStream {
    pub(crate) fn new(count: Edge, offset: Edge) -> Self {
        Self { count, offset, ties: None, postgres: false }
    }

    /// The same limit, which also keeps the rows that tie with the last one on `keys`.
    #[must_use]
    pub(crate) fn with_ties(mut self, keys: ExpressionExecutor) -> Self {
        self.ties = Some(keys);
        self
    }

    /// Applies the session semantics to whatever casts the two ends hold.
    #[must_use]
    pub(crate) fn in_session(mut self, session: &Session) -> Self {
        self.count = self.count.in_session(session);
        self.offset = self.offset.in_session(session);
        self.ties = self.ties.map(|keys| keys.in_session(session));
        self.postgres = session.postgres().is_some();
        self
    }

    /// How many rows are still wanted, given what has already been emitted.
    fn room(count: Option<u64>, taken: &Taken) -> Option<u64> {
        count.map(|count| count.saturating_sub(taken.emitted))
    }
}

impl Edge {
    #[must_use]
    pub(crate) fn in_session(self, session: &Session) -> Self {
        match self {
            Self::Read(prepared) => Self::Read(Box::new(prepared.in_session(session))),
            settled => settled,
        }
    }

    /// Working space sized for this end, which is nothing at all unless it is read off the rows.
    pub(crate) fn scratch(&self) -> ExpressionState {
        match self {
            Self::Read(prepared) => prepared.scratch(),
            Self::All | Self::Rows(_) => ExpressionState::default(),
        }
    }

    /// The number this end asks for, reading the chunk when that is where the number is.
    ///
    /// `None` is every row, which only a count answers. A null reads as every row too, because
    /// `LIMIT (SELECT NULL)` is every row on the pin, the same as `LIMIT NULL` written out.
    pub(crate) fn rows(
        &self,
        chunk: &Chunk,
        scratch: &mut ExpressionState,
        clause: &str,
        postgres: bool,
    ) -> Result<Option<u64>> {
        match self {
            Self::All => Ok(None),
            Self::Rows(rows) => Ok(Some(*rows)),
            Self::Read(prepared) => {
                let value = prepared.evaluate_one(chunk, scratch)?.value_at(0);
                if value.is_null() {
                    return Ok(None);
                }
                row_count(&value, clause, postgres).map(Some)
            }
        }
    }
}

impl Stream for LimitStream {
    type Local = Taken;

    fn local(&self) -> Taken {
        Taken {
            counting: self.count.scratch(),
            skipping: self.offset.scratch(),
            tying: self.ties.as_ref().map(ExpressionExecutor::scratch).unwrap_or_default(),
            ..Taken::default()
        }
    }

    /// Never, and this is the one operator in the tree that says so.
    ///
    /// How much of the limit has been used up is local state, and four instances each allowed to
    /// emit ten rows emit forty. Sharing a counter between them would fix the count and not the
    /// answer, because `LIMIT 10` with no `ORDER BY` would then return whichever ten rows the
    /// threads got to first, which is a different ten on every run. So the pipeline a limit is in
    /// runs on one thread, and the way a large query with a limit on it gets parallelism back is a
    /// top n, which sorts and is a sink and combines.
    fn parallel(&self) -> bool {
        false
    }

    fn stops_early(&self) -> bool {
        true
    }

    fn push(&self, chunk: &mut Chunk, taken: &mut Taken) -> Result<Progress> {
        let rows = chunk.len() as u64;
        // Nothing to take from and, more to the point, no row to read a bound out of. An empty
        // chunk is skipped by whoever is driving, so this is belt and braces rather than the way
        // the first chunk usually arrives.
        if rows == 0 {
            return Ok(Progress::More);
        }
        let (count, offset) = match taken.settled {
            Some(settled) => settled,
            None => {
                let count = self.count.rows(chunk, &mut taken.counting, "LIMIT", self.postgres)?;
                // No offset written and a null offset are the same thing, which is none skipped.
                let offset = self
                    .offset
                    .rows(chunk, &mut taken.skipping, "OFFSET", self.postgres)?
                    .unwrap_or(0);
                *taken.settled.insert((count, offset))
            }
        };
        let skipping = (offset - taken.skipped).min(rows);
        taken.skipped += skipping;
        let available = rows - skipping;
        let taking = match Self::room(count, taken) {
            Some(room) => room.min(available),
            None => available,
        };
        taken.emitted += taking;
        let mut end = skipping + taking;
        let mut progress = match Self::room(count, taken) {
            Some(0) => Progress::Done,
            _ => Progress::More,
        };
        if let (Some(keys), Progress::Done) = (&self.ties, progress) {
            // A count of nought takes no row, so there is no last row to tie with.
            if taking != 0 || (taken.last.is_some() && end < rows) {
                let mut columns = Vec::with_capacity(keys.len());
                keys.evaluate(chunk, &mut taken.tying, &mut columns)?;
                let at = |row: u64| -> Vec<Value> {
                    columns.iter().map(|column| column.value_at(row as usize)).collect()
                };
                if taking != 0 {
                    taken.last = Some(at(end - 1));
                }
                let last = taken.last.as_deref().unwrap_or_default();
                while end < rows && same(&at(end), last)? {
                    end += 1;
                }
                // Every row to the end of the chunk tied, so the next chunk can tie too.
                if end == rows {
                    progress = Progress::More;
                }
            }
        }
        if skipping != 0 || end != rows {
            let mut kept = Selection::with_capacity((end - skipping) as usize);
            for row in skipping..end {
                kept.push(row as usize);
            }
            keep(chunk, &kept)?;
        }
        Ok(progress)
    }
}

/// Whether two rows of sort keys tie, which a null does with a null, the way two rows are peers
/// in a window.
fn same(left: &[Value], right: &[Value]) -> Result<bool> {
    for (left, right) in left.iter().zip(right) {
        if brew_functions::common::order_with_nulls(left, right, false)?
            != std::cmp::Ordering::Equal
        {
            return Ok(false);
        }
    }
    Ok(true)
}

/// Narrow a chunk to the rows a selection kept, in place.
///
/// [`Chunk::select`] takes the chunk by value, because taking it by value is what lets it move the
/// payload into the new vectors rather than copy it, and a push operator has a `&mut` and not a
/// value. So the chunk is swapped out for an empty one, narrowed, and put back. The empty one is
/// never observed, since a failure here fails the query.
fn keep(chunk: &mut Chunk, kept: &Selection) -> Result<()> {
    let whole = std::mem::replace(chunk, Chunk::empty(&[]));
    *chunk = whole.select(kept)?;
    Ok(())
}

/// The limit driven through the trait rather than through a plan.
///
/// The plan level tests are in `tests.rs` and they go through `build`, which is the right place to
/// check that `LIMIT 3 OFFSET 1` answers with the rows it should. These check the part only the
/// trait has, which is when [`Progress::Done`] comes back, because that is the signal that stops a
/// scan and nothing above the operator can see it once the answer has been assembled.
#[cfg(test)]
mod tests {
    use brew_common::{LogicalType, Value};
    use brew_vector::{Data, Vector};

    use super::{Edge, LimitStream, Progress, Stream};
    use brew_vector::Chunk;

    fn chunk(values: &[i32]) -> Chunk {
        let column = Vector::flat(LogicalType::Integer, Data::Int32(values.to_vec().into()))
            .expect("integers are an i32 layout");
        Chunk::new(vec![column]).expect("one column is one length")
    }

    fn rows(chunk: &Chunk) -> Vec<Value> {
        (0..chunk.len()).map(|row| chunk.value_at(row, 0)).collect()
    }

    #[test]
    fn the_chunk_that_fills_the_count_is_the_one_that_says_done() {
        let limit = LimitStream::new(Edge::Rows(3), Edge::Rows(0));
        let mut taken = limit.local();

        let mut first = chunk(&[1, 2]);
        assert_eq!(limit.push(&mut first, &mut taken).expect("two rows fit"), Progress::More);
        assert_eq!(rows(&first), vec![Value::Integer(1), Value::Integer(2)]);

        let mut second = chunk(&[3, 4]);
        assert_eq!(limit.push(&mut second, &mut taken).expect("one row fits"), Progress::Done);
        assert_eq!(rows(&second), vec![Value::Integer(3)]);
    }

    #[test]
    fn an_offset_that_falls_inside_a_chunk_is_counted_in_rows() {
        let limit = LimitStream::new(Edge::All, Edge::Rows(3));
        let mut taken = limit.local();

        let mut first = chunk(&[1, 2]);
        assert_eq!(limit.push(&mut first, &mut taken).expect("all skipped"), Progress::More);
        assert!(first.is_empty());

        let mut second = chunk(&[3, 4, 5]);
        assert_eq!(limit.push(&mut second, &mut taken).expect("one more skipped"), Progress::More);
        assert_eq!(rows(&second), vec![Value::Integer(4), Value::Integer(5)]);
    }

    /// `LIMIT 0` is a query that reads nothing, and it is worth its own test because the count is
    /// reached before a row has been seen, which is the one path where the operator is finished on
    /// the call that starts it.
    #[test]
    fn a_limit_of_nothing_is_done_on_the_first_chunk() {
        let limit = LimitStream::new(Edge::Rows(0), Edge::Rows(0));
        let mut taken = limit.local();
        let mut first = chunk(&[1, 2]);
        assert_eq!(limit.push(&mut first, &mut taken).expect("nothing wanted"), Progress::Done);
        assert!(first.is_empty());
    }

    /// An instance's counters are its own, which is what makes the operator shareable. Two locals
    /// off one limit both get their own three rows.
    #[test]
    fn two_instances_of_one_limit_do_not_share_a_count() {
        let limit = LimitStream::new(Edge::Rows(3), Edge::Rows(0));
        let mut one = limit.local();
        let mut two = limit.local();

        let mut first = chunk(&[1, 2, 3]);
        assert_eq!(limit.push(&mut first, &mut one).expect("three rows"), Progress::Done);
        let mut second = chunk(&[4, 5, 6]);
        assert_eq!(limit.push(&mut second, &mut two).expect("three rows"), Progress::Done);
        assert_eq!(rows(&second), vec![Value::Integer(4), Value::Integer(5), Value::Integer(6)]);
    }
}
