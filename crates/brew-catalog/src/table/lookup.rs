//! Point, range, and prefix key lookups on [`Table`].

use brew_common::{LogicalType, Result, Value};
use brew_vector::Chunk;

use crate::points::{Edge, Order, Point, Reach, Spot, looks_up};

use super::Table;

impl Table {
    /// The row whose key over the columns `key` is `values`, with the columns `columns`, found
    /// where the table noted the key rather than by reading the table, `13-the-point-path.md`.
    ///
    /// `None` when that would not answer what the plan does: `key` is not the columns of one of the
    /// table's keys, or a value is not one [`looks_up`] takes for its column as it is.
    ///
    /// # Errors
    ///
    /// If the rows cannot be read.
    pub fn point(
        &self,
        key: &[usize],
        values: &[Value],
        columns: &[usize],
    ) -> Result<Option<Point>> {
        Ok(self.spot(key, values, columns)?.map(|found| match found {
            Some((_, chunk)) => Point::Found(chunk),
            None => Point::Absent,
        }))
    }

    /// The first `limit` rows in the order of the key over the one column `key` whose key is on
    /// the `reach` side of `value`, the highest key first when `descending`, with the columns
    /// `columns`, read where the table noted the keys rather than by reading the table.
    ///
    /// `None` when that would not answer what the plan does: `key` is not one of the table's keys
    /// on its own, or its column and `value` are not both of the integer types or both `VARCHAR`.
    ///
    /// # Errors
    ///
    /// If the rows cannot be read.
    pub fn range(
        &self,
        key: usize,
        (reach, value): (Reach, &Value),
        descending: bool,
        limit: usize,
        columns: &[usize],
    ) -> Result<Option<Vec<Chunk>>> {
        let Some(field) = self.columns.get(key) else { return Ok(None) };
        let int = matches!(field.ty, LogicalType::Integer | LogicalType::BigInt);
        let bound = match value {
            Value::Integer(value) if int => Edge::Int(i64::from(*value)),
            Value::BigInt(value) if int => Edge::Int(*value),
            Value::Varchar(value) if field.ty == LogicalType::Varchar => Edge::Text(value),
            _ => return Ok(None),
        };
        let Some((which, _)) = self.held(&[key]) else { return Ok(None) };
        if columns.iter().any(|&column| column >= self.columns.len()) {
            return Ok(None);
        }
        let reach = (reach, bound);
        self.points
            .range(which, &self.rows, self.placed, key, reach, descending, limit, columns)
            .map(Some)
    }

    /// Which of the keys and plain unique indexes, in the order of [`Self::guards`], is over the
    /// columns `key` in any order, and its columns in its own order.
    fn held(&self, key: &[usize]) -> Option<(usize, &[usize])> {
        // The same columns in any order, which with as many of them as the key has is each once.
        let same = |held: &[usize]| {
            held.len() == key.len() && held.iter().all(|column| key.contains(column))
        };
        let unique = self.indexes.iter().filter(|index| index.unique && index.plain);
        self.keys
            .iter()
            .map(|held| held.columns.as_slice())
            .chain(unique.map(|index| index.columns.as_slice()))
            .enumerate()
            .find(|(_, held)| same(held))
    }

    /// The keys and plain indexes a read of a range over the front of a key reads through: those of
    /// [`Self::held`] in its order, then the plain indexes that are not unique. Each comes with its
    /// place among them and whether it is a key or a unique index.
    fn fronted(&self) -> impl Iterator<Item = (usize, &[usize], bool)> {
        let unique = self.indexes.iter().filter(|index| index.unique && index.plain);
        let other = self.indexes.iter().filter(|index| !index.unique && index.plain);
        self.keys
            .iter()
            .map(|held| (held.columns.as_slice(), true))
            .chain(unique.map(|index| (index.columns.as_slice(), true)))
            .chain(other.map(|index| (index.columns.as_slice(), false)))
            .enumerate()
            .map(|(which, (columns, unique))| (which, columns, unique))
    }

    /// The first of [`Self::fronted`] whose first columns are `front` in any order, followed by
    /// `next` when there is one, with its place, its columns and whether it is unique.
    fn front_of(&self, front: &[usize], next: Option<usize>) -> Option<(usize, &[usize], bool)> {
        self.fronted().find(|&(_, held, _)| {
            let width = front.len() + usize::from(next.is_some());
            held.len() >= width
                && held[..front.len()].iter().all(|column| front.contains(column))
                && next.is_none_or(|next| held[front.len()] == next)
        })
    }

    /// Whether [`Self::prefix`] can read the rows whose columns `front` are given, through a key or
    /// an index whose next column is `next` when there is one, given values of their types.
    #[must_use]
    pub fn reads_front(&self, front: &[usize], next: Option<usize>) -> bool {
        let distinct = front.iter().enumerate().all(|(at, column)| !front[..at].contains(column));
        !front.is_empty()
            && distinct
            && next.is_none_or(|next| !front.contains(&next) && self.orders_by(next))
            && self.front_of(front, next).is_some()
    }

    /// Whether the normalized form of a key sorts a column the way the plan does, for an order or
    /// a bound on it: integers, dates, timestamps and text by its bytes. A float has two zeros and
    /// any number of NaNs, and the rest are left to the plan.
    fn orders_by(&self, column: usize) -> bool {
        self.columns.get(column).is_some_and(|field| {
            matches!(
                field.ty,
                LogicalType::Boolean
                    | LogicalType::TinyInt
                    | LogicalType::SmallInt
                    | LogicalType::Integer
                    | LogicalType::BigInt
                    | LogicalType::Date
                    | LogicalType::Timestamp
                    | LogicalType::Varchar
            )
        })
    }

    /// The rows whose columns `front` hold `values`, read where a key or a plain index whose
    /// first columns those are holds them rather than by reading the table,
    /// `13-the-point-path.md` section 13.4. With `bound` only the rows whose next column of the key
    /// is on its side of the value, and with `order` at most `limit` of them in the order of that
    /// column, the highest first when it says so. Without `order` the rows come in the table's
    /// order, the first `limit` of them, and only when no more than `most` hold the front.
    ///
    /// `None` when that would not answer what the plan does: no key or plain index fits, a value
    /// is not one [`looks_up`] takes for its column as it is, or see `Points::prefix`.
    ///
    /// # Errors
    ///
    /// If the rows cannot be read.
    pub fn prefix(
        &self,
        (front, values): (&[usize], &[Value]),
        bound: Option<(usize, Reach, &Value)>,
        order: Option<(usize, bool)>,
        (limit, most): (usize, usize),
        columns: &[usize],
    ) -> Result<Option<Vec<Chunk>>> {
        let next = match (bound, order) {
            (Some((bounded, ..)), Some((ordered, _))) if bounded != ordered => return Ok(None),
            (Some((next, ..)), _) | (None, Some((next, _))) => Some(next),
            (None, None) => None,
        };
        let looked = |column: usize, value: &Value| {
            self.columns.get(column).is_some_and(|field| looks_up(value, &field.ty))
        };
        let fits = front.len() == values.len()
            && front.iter().zip(values).all(|(&column, value)| looked(column, value))
            && bound.is_none_or(|(column, _, value)| looked(column, value));
        if !fits
            || !self.reads_front(front, next)
            || columns.iter().any(|&column| column >= self.columns.len())
        {
            return Ok(None);
        }
        let Some((which, held, unique)) = self.front_of(front, next) else { return Ok(None) };
        // In the key's own order.
        let values: Vec<Value> = held[..front.len()]
            .iter()
            .filter_map(|column| front.iter().position(|at| at == column))
            .map(|at| values[at].clone())
            .collect();
        let order = order.map_or(Order::Rows, |(_, descending)| Order::Key(descending));
        self.points.prefix(
            (which, unique),
            &self.rows,
            self.placed,
            held,
            &values,
            bound.map(|(_, reach, value)| (reach, value)),
            order,
            (limit, most),
            columns,
        )
    }

    /// Every column of a key or a plain index, which a write where the row is leaves alone, since
    /// the keys held for the next read would be wrong.
    pub(super) fn keyed(&self) -> Vec<usize> {
        let mut keyed: Vec<usize> =
            self.fronted().flat_map(|(_, held, _)| held.iter().copied()).collect();
        keyed.sort_unstable();
        keyed.dedup();
        keyed
    }

    /// The columns of each key and plain unique index, each in its own order, which are the keys a
    /// lookup finds rows by and a checkpoint seals into runs, see [`crate::sealed`].
    #[must_use]
    pub fn point_keys(&self) -> Vec<&[usize]> {
        let unique = self.indexes.iter().filter(|index| index.unique && index.plain);
        self.keys
            .iter()
            .map(|held| held.columns.as_slice())
            .chain(unique.map(|index| index.columns.as_slice()))
            .collect()
    }

    /// Whether [`Self::point`] can find a row by the columns `key`, given values of their types.
    #[must_use]
    pub fn finds_by(&self, key: &[usize]) -> bool {
        self.held(key).is_some()
    }

    /// Whether [`Self::range`] can read the rows in the order of the one column `key`, given a
    /// bound of its type.
    #[must_use]
    pub fn ranges_by(&self, key: usize) -> bool {
        let ranged = self.columns.get(key).is_some_and(|field| {
            matches!(field.ty, LogicalType::Integer | LogicalType::BigInt | LogicalType::Varchar)
        });
        ranged && self.held(&[key]).is_some_and(|(_, held)| held == [key])
    }

    /// [`Self::point`], with where the row is beside it, for a write to the row there.
    ///
    /// # Errors
    ///
    /// If the rows cannot be read.
    pub fn spot(
        &self,
        key: &[usize],
        values: &[Value],
        columns: &[usize],
    ) -> Result<Option<Option<(Spot, Chunk)>>> {
        let fits = key.len() == values.len()
            && key.iter().zip(values).all(|(&column, value)| {
                self.columns.get(column).is_some_and(|field| looks_up(value, &field.ty))
            });
        let Some((which, held)) = self.held(key) else { return Ok(None) };
        if !fits || columns.iter().any(|&column| column >= self.columns.len()) {
            return Ok(None);
        }
        // In the key's own order, so one key is always looked up by the same columns.
        let ordered: Vec<Value>;
        let values = if held == key {
            values
        } else {
            ordered = held
                .iter()
                .filter_map(|column| key.iter().position(|at| at == column))
                .map(|at| values[at].clone())
                .collect();
            &ordered
        };
        self.points.seek(which, &self.rows, self.placed, held, values, columns).map(Some)
    }
}
