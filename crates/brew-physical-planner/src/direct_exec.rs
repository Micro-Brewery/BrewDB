//! Stateless direct keyed execution primitives, value/row coercion helpers, and `EXPLAIN` plan
//! formatting shared across `brew-exec-vectorized`, `brew-exec-compiled`, and `brew-engine`.

use std::fmt;

use brew_common::{DeclaredType, Field, LogicalType, Result, Value};
use brew_storage::{Point, PointLookup, Reach, Spot};
use brew_vector::{Chunk, Vector};

/// Executes a direct single-row point lookup by key over `lookup`, projecting `columns`.
///
/// Returns `Ok(None)` when the backing storage cannot answer the point lookup by key (signaling
/// fallback to full query planning/execution), `Ok(Some(Vec::new()))` when the key is absent, and
/// `Ok(Some(vec![chunk]))` when the row is found.
///
/// # Errors
/// Propagates storage read errors from [`PointLookup::point`].
pub fn execute_point(
    lookup: &dyn PointLookup,
    key: &[usize],
    values: &[Value],
    columns: &[usize],
) -> Result<Option<Vec<Chunk>>> {
    let Some(point) = lookup.point(key, values, columns)? else {
        return Ok(None);
    };
    let chunks = match point {
        Point::Absent => Vec::new(),
        Point::Found(chunk) => vec![chunk],
    };
    Ok(Some(chunks))
}

/// Executes a direct bounded range scan over a single key column on `lookup`, projecting `columns`.
///
/// Returns `Ok(None)` when the backing storage cannot answer the range scan by key.
///
/// # Errors
/// Propagates storage read errors from [`PointLookup::range`].
pub fn execute_range(
    lookup: &dyn PointLookup,
    key: usize,
    bound: (Reach, &Value),
    descending: bool,
    limit: usize,
    columns: &[usize],
) -> Result<Option<Vec<Chunk>>> {
    lookup.range(key, bound, descending, limit, columns)
}

/// Executes a direct prefix/front scan over a composite key or index on `lookup`, projecting
/// `columns`.
///
/// `limits` is `(limit, most)`: when the storage returns more than `limits.1` total rows across
/// all chunks (for instance when `limit = most + 1` is passed to probe whether an un-limited query
/// exceeds the direct fast-path row cap), this returns `Ok(None)` to fall back to the full plan.
///
/// # Errors
/// Propagates storage read errors from [`PointLookup::prefix`].
pub fn execute_prefix(
    lookup: &dyn PointLookup,
    front: (&[usize], &[Value]),
    bound: Option<(usize, Reach, &Value)>,
    order: Option<(usize, bool)>,
    limits: (usize, usize),
    columns: &[usize],
) -> Result<Option<Vec<Chunk>>> {
    let read = lookup.prefix(front, bound, order, limits, columns)?;
    Ok(read.filter(|chunks| chunks.iter().map(Chunk::len).sum::<usize>() <= limits.1))
}

/// Executes a direct keyed spot lookup over `lookup`, returning the physical [`Spot`] and
/// projected row [`Chunk`] when present.
///
/// Returns `Ok(None)` when the storage cannot answer by key, `Ok(Some(None))` when no row holds
/// the key, and `Ok(Some(Some((spot, chunk))))` when found.
///
/// # Errors
/// Propagates storage read errors from [`PointLookup::spot`].
pub fn execute_spot(
    lookup: &dyn PointLookup,
    key: &[usize],
    values: &[Value],
    columns: &[usize],
) -> Result<Option<Option<(Spot, Chunk)>>> {
    lookup.spot(key, values, columns)
}

/// Builds the output [`Chunk`] list for a `RETURNING` column projection over `rows`, where each
/// row's values already match their target column types.
///
/// Returns an empty [`Vec`] when `rows` is empty, otherwise a single [`Chunk`] holding the
/// projected columns.
///
/// # Errors
/// Propagates vector assembly or chunk validation errors.
pub fn returning_chunks(
    columns: &[usize],
    types: &[LogicalType],
    rows: &[&[Value]],
) -> Result<Vec<Chunk>> {
    if rows.is_empty() {
        return Ok(Vec::new());
    }
    let vectors = columns
        .iter()
        .zip(types.iter())
        .map(|(&at, ty)| {
            let values = rows.iter().map(|row| row[at].clone()).collect::<Vec<_>>();
            Vector::from_values(ty.clone(), &values)
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(vec![Chunk::new(vectors)?])
}

/// Whether a value goes into a column of this PostgreSQL declared type with no change.
///
/// A `name` holds at most 63 bytes, and a `varchar(n)` or a `char(n)` at most `n` characters. A
/// `char(n)` value is kept with no trailing spaces. A value that the length rule of its type cuts,
/// refuses, or changes is left to the full plan, which applies the rule. A string of `n` bytes or
/// less has `n` characters or less, so the check counts no characters. A string for a column of
/// another declared type is left to the plan too.
#[must_use]
pub fn fits_declared(value: &Value, declared: Option<DeclaredType>) -> bool {
    const NAME: u32 = 19;
    const BPCHAR: u32 = 1042;
    const VARCHAR: u32 = 1043;
    const TEXT: u32 = 25;
    let (Value::Varchar(text), Some(declared)) = (value, declared) else { return true };
    let max = match declared.oid {
        NAME => 63,
        VARCHAR | BPCHAR if declared.typmod >= 4 => (declared.typmod - 4) as usize,
        TEXT | VARCHAR | BPCHAR => return true,
        _ => return false,
    };
    text.len() <= max && !(declared.oid == BPCHAR && text.ends_with(' '))
}

/// Whether a value of type `from` goes into a column of type `to` by one of the direct-path casts:
/// an integer into another integer or a `DOUBLE`, and a `FLOAT` into a `DOUBLE`.
///
/// An integer that does not fit a narrower integer fails the cast, leaving the full plan to reject
/// it in its own words.
#[must_use]
pub fn widens(from: &LogicalType, to: &LogicalType) -> bool {
    (from.is_integer() && (to.is_integer() || matches!(to, LogicalType::Double)))
        || (matches!(from, LogicalType::Float) && matches!(to, LogicalType::Double))
}

/// Whether a column of type `ty` never holds a `TIMESTAMPTZ`, and so formats identically in every
/// session. Only flat types return `true`, leaving nested types to carry session context whatever
/// they hold.
#[must_use]
pub fn unzoned(ty: &LogicalType) -> bool {
    use LogicalType as T;
    matches!(
        ty,
        T::Null
            | T::Boolean
            | T::TinyInt
            | T::SmallInt
            | T::Integer
            | T::BigInt
            | T::HugeInt
            | T::UTinyInt
            | T::USmallInt
            | T::UInteger
            | T::UBigInt
            | T::UHugeInt
            | T::Float
            | T::Double
            | T::Varchar
            | T::Blob
            | T::Uuid
            | T::Date
            | T::Time
            | T::TimeTz
            | T::Timestamp
            | T::TimestampS
            | T::TimestampMs
            | T::TimestampNs
            | T::TimeNs
    )
}

/// Computes `was + by` (or `was - by` when `minus` is `true`) for a direct additive update on a
/// column of type `ty`.
///
/// Returns `None` for non-integer/non-decimal values, mismatched decimal scales that would need
/// rounding, or overflow, leaving those cases to the full plan.
#[must_use]
pub fn shifted(was: &Value, by: &Value, minus: bool, ty: &LogicalType) -> Option<Value> {
    let wide = |value: &Value| match value {
        Value::Integer(value) => Some(i128::from(*value)),
        Value::BigInt(value) => Some(i128::from(*value)),
        _ => None,
    };
    if by.is_null() || was.is_null() {
        let added =
            matches!(ty, LogicalType::Integer | LogicalType::BigInt | LogicalType::Decimal { .. });
        return added.then_some(Value::Null);
    }
    if let LogicalType::Decimal { width, scale } = *ty {
        // Exact arithmetic only, so anything needing rounding into the column's scale falls back
        // to the plan.
        let Value::Decimal { unscaled: was, scale: held, .. } = *was else { return None };
        let by = match *by {
            Value::Decimal { unscaled, scale: given, .. } if given <= scale && held == scale => {
                unscaled.checked_mul(10_i128.checked_pow(u32::from(scale - given))?)?
            }
            Value::Integer(_) | Value::BigInt(_) if held == scale => {
                wide(by)?.checked_mul(10_i128.checked_pow(u32::from(scale))?)?
            }
            _ => return None,
        };
        let value = if minus { was.checked_sub(by)? } else { was.checked_add(by)? };
        let fits = value.checked_abs()? < 10_i128.checked_pow(u32::from(width))?;
        return fits.then_some(Value::Decimal { unscaled: value, width, scale });
    }
    let (was, by) = (wide(was)?, wide(by)?);
    let value = if minus { was - by } else { was + by };
    match ty {
        LogicalType::Integer => {
            i32::try_from(by).ok()?;
            Some(Value::Integer(i32::try_from(value).ok()?))
        }
        LogicalType::BigInt => Some(Value::BigInt(i64::try_from(value).ok()?)),
        _ => None,
    }
}

/// Unescapes a SQL single-quoted string literal (`''` -> `'`), returning `None` if `text` is not
/// a single properly-quoted literal.
#[must_use]
pub fn quoted_text(text: &str) -> Option<String> {
    let inner = text.strip_prefix('\'')?.strip_suffix('\'')?;
    let mut out = String::with_capacity(inner.len());
    let mut chars = inner.chars();
    while let Some(c) = chars.next() {
        if c == '\'' && chars.next() != Some('\'') {
            return None;
        }
        out.push(c);
    }
    Some(out)
}

/// Whether the key values of a direct keyed read or write fit the key columns under
/// [`fits_declared`].
#[must_use]
pub fn keys_fit(
    columns: &[Field],
    declared: impl Fn(usize) -> Option<DeclaredType>,
    key: &[usize],
    values: &[Value],
) -> bool {
    key.iter()
        .zip(values)
        .all(|(&at, value)| at < columns.len() && fits_declared(value, declared(at)))
}

/// Coerces `value` to `target_ty` under the direct-path rules: enforces [`fits_declared`], passes
/// through `Value::Null` and values already matching `target_ty`, and casts values accepted by
/// [`widens`].
///
/// Returns `None` when the value does not fit `declared`, requires a cast outside [`widens`], or
/// overflows during casting.
#[must_use]
pub fn coerce_value(
    value: &Value,
    target_ty: &LogicalType,
    declared: Option<DeclaredType>,
) -> Option<Value> {
    if !fits_declared(value, declared) {
        None
    } else if value.is_null() {
        Some(Value::Null)
    } else if value.is_of(target_ty) {
        Some(value.clone())
    } else if widens(&value.logical_type(), target_ty) {
        brew_functions::common::cast::cast_value(value, target_ty, false).ok()
    } else {
        None
    }
}

/// Whether a positional `values` row already matches `columns` in table order without copying or
/// casting: `targets` must map `0..columns.len()` identically, `values.len() == columns.len()`,
/// every non-null value must already be of its column's [`LogicalType`], no null may target a
/// `NOT NULL` column, and every value must satisfy [`fits_declared`].
#[must_use]
pub fn row_matches_as_given(
    columns: &[Field],
    declared: impl Fn(usize) -> Option<DeclaredType>,
    targets: &[usize],
    values: &[Value],
) -> bool {
    values.len() == columns.len()
        && targets.len() == columns.len()
        && targets.iter().enumerate().all(|(column, &at)| at == column)
        && values.iter().zip(columns).enumerate().all(|(at, (value, field))| {
            let typed = if value.is_null() { !field.not_null } else { value.is_of(&field.ty) };
            typed && fits_declared(value, declared(at))
        })
}

/// Direct fast-path execution plan shapes formatted for `EXPLAIN`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DirectPlanShape<'a> {
    /// Direct single-row point lookup by key (`POINT Lookup table(k1, k2)`).
    Point {
        /// Unqualified table name.
        table: &'a str,
        /// Key column names in lookup order.
        key_columns: &'a [&'a str],
    },
    /// Direct bounded range scan over a key (`Range table(k)`).
    Range {
        /// Unqualified table name.
        table: &'a str,
        /// Key column names in range order.
        key_columns: &'a [&'a str],
    },
    /// Direct prefix/front scan over a composite key or index (`Range table(k1, k2)`).
    Prefix {
        /// Unqualified table name.
        table: &'a str,
        /// Key column names in prefix order.
        key_columns: &'a [&'a str],
    },
    /// Direct single-row or multi-row insert (`InsertOne table` / `InsertRows table`).
    Insert {
        /// Unqualified table name.
        table: &'a str,
        /// Number of inserted rows (`1` formats as `InsertOne`, otherwise `InsertRows`).
        row_count: usize,
    },
    /// Direct single-row delete by key (`DeleteOne table(k1, ...)`).
    Delete {
        /// Unqualified table name.
        table: &'a str,
        /// Key column names in lookup order.
        key_columns: &'a [&'a str],
    },
    /// Direct single-row update by key (`UpdateOne` / `DeltaOne table(k1, ...) SET c1, ...`).
    Update {
        /// Unqualified table name.
        table: &'a str,
        /// Key column names in lookup order.
        key_columns: &'a [&'a str],
        /// Updated column names in `SET` order.
        set_columns: &'a [&'a str],
        /// Whether every `SET` expression is an additive delta (`DeltaOne` vs `UpdateOne`).
        delta: bool,
    },
    /// Direct single-row upsert by key (`Upsert table(k1, ...)`).
    Upsert {
        /// Unqualified table name.
        table: &'a str,
        /// Key column names in conflict-key order.
        key_columns: &'a [&'a str],
    },
}

impl fmt::Display for DirectPlanShape<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match *self {
            Self::Point { table, key_columns } => {
                write!(f, "POINT Lookup {table}({})", key_columns.join(", "))
            }
            Self::Range { table, key_columns } | Self::Prefix { table, key_columns } => {
                write!(f, "Range {table}({})", key_columns.join(", "))
            }
            Self::Insert { table, row_count } => {
                let plan = if row_count == 1 { "InsertOne" } else { "InsertRows" };
                write!(f, "{plan} {table}")
            }
            Self::Delete { table, key_columns } => {
                write!(f, "DeleteOne {table}({})", key_columns.join(", "))
            }
            Self::Update { table, key_columns, set_columns, delta } => {
                let plan = if delta { "DeltaOne" } else { "UpdateOne" };
                write!(
                    f,
                    "{plan} {table}({}) SET {}",
                    key_columns.join(", "),
                    set_columns.join(", ")
                )
            }
            Self::Upsert { table, key_columns } => {
                write!(f, "Upsert {table}({})", key_columns.join(", "))
            }
        }
    }
}

/// Formats a [`DirectPlanShape`] into its canonical `EXPLAIN` string.
#[must_use]
pub fn format_direct_plan(shape: DirectPlanShape<'_>) -> String {
    shape.to_string()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Debug)]
    struct StubLookup {
        rows: Vec<(i32, i32, String)>,
        supported: bool,
    }

    impl StubLookup {
        fn project(&self, row: &(i32, i32, String), columns: &[usize]) -> Result<Chunk> {
            let mut vectors = Vec::with_capacity(columns.len());
            for &col in columns {
                let vec = match col {
                    0 => Vector::from_values(LogicalType::Integer, &[Value::Integer(row.0)])?,
                    1 => Vector::from_values(LogicalType::Integer, &[Value::Integer(row.1)])?,
                    2 => Vector::from_values(
                        LogicalType::Varchar,
                        &[Value::Varchar(row.2.clone())],
                    )?,
                    _ => unreachable!("invalid column {col}"),
                };
                vectors.push(vec);
            }
            Chunk::new(vectors)
        }
    }

    impl PointLookup for StubLookup {
        fn point(&self, key: &[usize], values: &[Value], columns: &[usize]) -> Result<Option<Point>> {
            if !self.supported || key != [0] {
                return Ok(None);
            }
            let [Value::Integer(target)] = values else { return Ok(None) };
            let Some(row) = self.rows.iter().find(|r| r.0 == *target) else {
                return Ok(Some(Point::Absent));
            };
            Ok(Some(Point::Found(self.project(row, columns)?)))
        }

        fn range(
            &self,
            key: usize,
            bound: (Reach, &Value),
            descending: bool,
            limit: usize,
            columns: &[usize],
        ) -> Result<Option<Vec<Chunk>>> {
            if !self.supported || key != 0 {
                return Ok(None);
            }
            let Value::Integer(target) = *bound.1 else { return Ok(None) };
            let mut matched: Vec<&(i32, i32, String)> = self
                .rows
                .iter()
                .filter(|r| match bound.0 {
                    Reach::AtLeast => r.0 >= target,
                    Reach::Above => r.0 > target,
                    Reach::AtMost => r.0 <= target,
                    Reach::Below => r.0 < target,
                })
                .collect();
            matched.sort_by_key(|r| r.0);
            if descending {
                matched.reverse();
            }
            matched.truncate(limit);
            let chunks = matched
                .into_iter()
                .map(|row| self.project(row, columns))
                .collect::<Result<Vec<_>>>()?;
            Ok(Some(chunks))
        }

        fn prefix(
            &self,
            front: (&[usize], &[Value]),
            bound: Option<(usize, Reach, &Value)>,
            order: Option<(usize, bool)>,
            (limit, _most): (usize, usize),
            columns: &[usize],
        ) -> Result<Option<Vec<Chunk>>> {
            if !self.supported || front.0 != [0] {
                return Ok(None);
            }
            let [Value::Integer(k0)] = front.1 else { return Ok(None) };
            let mut matched: Vec<&(i32, i32, String)> = self
                .rows
                .iter()
                .filter(|r| r.0 == *k0)
                .filter(|r| match bound {
                    None => true,
                    Some((1, reach, Value::Integer(k1))) => match reach {
                        Reach::AtLeast => r.1 >= *k1,
                        Reach::Above => r.1 > *k1,
                        Reach::AtMost => r.1 <= *k1,
                        Reach::Below => r.1 < *k1,
                    },
                    _ => false,
                })
                .collect();
            if let Some((1, desc)) = order {
                matched.sort_by_key(|r| r.1);
                if desc {
                    matched.reverse();
                }
            }
            matched.truncate(limit);
            let chunks = matched
                .into_iter()
                .map(|row| self.project(row, columns))
                .collect::<Result<Vec<_>>>()?;
            Ok(Some(chunks))
        }

        fn spot(
            &self,
            key: &[usize],
            values: &[Value],
            columns: &[usize],
        ) -> Result<Option<Option<(Spot, Chunk)>>> {
            if !self.supported || key != [0] {
                return Ok(None);
            }
            let [Value::Integer(target)] = values else { return Ok(None) };
            let Some((idx, row)) = self.rows.iter().enumerate().find(|(_, r)| r.0 == *target) else {
                return Ok(Some(None));
            };
            let spot = Spot { part: 0, place: idx as u32, number: idx as u64 };
            Ok(Some(Some((spot, self.project(row, columns)?))))
        }
    }

    fn sample_lookup() -> StubLookup {
        StubLookup {
            rows: vec![
                (1, 10, "a".into()),
                (1, 20, "b".into()),
                (1, 30, "c".into()),
                (2, 5, "d".into()),
                (3, 15, "e".into()),
            ],
            supported: true,
        }
    }

    #[test]
    fn execute_point_found_absent_and_unsupported() {
        let lookup = sample_lookup();
        let found = execute_point(&lookup, &[0], &[Value::Integer(2)], &[0, 2]).unwrap().unwrap();
        assert_eq!(found.len(), 1);
        assert_eq!(found[0].len(), 1);
        assert_eq!(found[0].column(0).unwrap().value_at(0), Value::Integer(2));
        assert_eq!(found[0].column(1).unwrap().value_at(0), Value::Varchar("d".into()));

        let absent = execute_point(&lookup, &[0], &[Value::Integer(99)], &[0, 2]).unwrap().unwrap();
        assert!(absent.is_empty());

        let unsupported = StubLookup { rows: Vec::new(), supported: false };
        assert!(execute_point(&unsupported, &[0], &[Value::Integer(1)], &[0]).unwrap().is_none());
    }

    #[test]
    fn execute_range_ascending_and_descending() {
        let lookup = sample_lookup();
        let asc = execute_range(&lookup, 0, (Reach::AtLeast, &Value::Integer(2)), false, 10, &[0])
            .unwrap()
            .unwrap();
        let vals: Vec<Value> = asc.iter().map(|c| c.column(0).unwrap().value_at(0)).collect();
        assert_eq!(vals, vec![Value::Integer(2), Value::Integer(3)]);

        let desc = execute_range(&lookup, 0, (Reach::AtLeast, &Value::Integer(2)), true, 1, &[0])
            .unwrap()
            .unwrap();
        let vals: Vec<Value> = desc.iter().map(|c| c.column(0).unwrap().value_at(0)).collect();
        assert_eq!(vals, vec![Value::Integer(3)]);
    }

    #[test]
    fn execute_prefix_respects_bound_order_and_most_cap() {
        let lookup = sample_lookup();
        let res = execute_prefix(
            &lookup,
            (&[0], &[Value::Integer(1)]),
            Some((1, Reach::Above, &Value::Integer(10))),
            Some((1, true)),
            (10, 10),
            &[1, 2],
        )
        .unwrap()
        .unwrap();
        let keys: Vec<Value> = res.iter().map(|c| c.column(0).unwrap().value_at(0)).collect();
        assert_eq!(keys, vec![Value::Integer(30), Value::Integer(20)]);

        // Un-limited probe: limit = most + 1 = 3, most = 2; 3 matching rows exceeds `most` -> None.
        let capped = execute_prefix(
            &lookup,
            (&[0], &[Value::Integer(1)]),
            None,
            Some((1, false)),
            (3, 2),
            &[1],
        )
        .unwrap();
        assert!(capped.is_none());
    }

    #[test]
    fn execute_spot_found_and_absent() {
        let lookup = sample_lookup();
        let (spot, chunk) =
            execute_spot(&lookup, &[0], &[Value::Integer(2)], &[0, 2]).unwrap().unwrap().unwrap();
        assert_eq!(spot, Spot { part: 0, place: 3, number: 3 });
        assert_eq!(chunk.column(1).unwrap().value_at(0), Value::Varchar("d".into()));

        assert!(execute_spot(&lookup, &[0], &[Value::Integer(99)], &[0]).unwrap().unwrap().is_none());
    }

    #[test]
    fn returning_chunks_empty_and_projected() {
        let empty = returning_chunks(&[0], &[LogicalType::Integer], &[]).unwrap();
        assert!(empty.is_empty());

        let r0 = [Value::Integer(1), Value::Varchar("alice".into()), Value::BigInt(100)];
        let r1 = [Value::Integer(2), Value::Varchar("bob".into()), Value::BigInt(200)];
        let chunks = returning_chunks(
            &[2, 1],
            &[LogicalType::BigInt, LogicalType::Varchar],
            &[&r0, &r1],
        )
        .unwrap();
        assert_eq!(chunks.len(), 1);
        assert_eq!(chunks[0].len(), 2);
        assert_eq!(chunks[0].column(0).unwrap().value_at(0), Value::BigInt(100));
        assert_eq!(chunks[0].column(0).unwrap().value_at(1), Value::BigInt(200));
        assert_eq!(chunks[0].column(1).unwrap().value_at(0), Value::Varchar("alice".into()));
        assert_eq!(chunks[0].column(1).unwrap().value_at(1), Value::Varchar("bob".into()));
    }

    #[test]
    fn fits_declared_rules() {
        let text = DeclaredType { oid: 25, typmod: -1 };
        let varchar4 = DeclaredType { oid: 1043, typmod: 8 }; // 8 - 4 = 4
        let varchar_unbounded = DeclaredType { oid: 1043, typmod: -1 };
        let bpchar4 = DeclaredType { oid: 1042, typmod: 8 };
        let name = DeclaredType { oid: 19, typmod: -1 };
        let other = DeclaredType { oid: 9999, typmod: -1 };

        // Non-varchar or undeclared always fits.
        assert!(fits_declared(&Value::Integer(42), Some(other)));
        assert!(fits_declared(&Value::Varchar("anything".into()), None));

        // TEXT and unbounded VARCHAR accept any string.
        assert!(fits_declared(&Value::Varchar("abcdef".into()), Some(text)));
        assert!(fits_declared(&Value::Varchar("abcdef".into()), Some(varchar_unbounded)));

        // Bounded VARCHAR checks byte length <= max.
        assert!(fits_declared(&Value::Varchar("abcd".into()), Some(varchar4)));
        assert!(!fits_declared(&Value::Varchar("abcde".into()), Some(varchar4)));

        // Bounded BPCHAR rejects trailing spaces and strings > max.
        assert!(fits_declared(&Value::Varchar("abc".into()), Some(bpchar4)));
        assert!(!fits_declared(&Value::Varchar("abc ".into()), Some(bpchar4)));
        assert!(!fits_declared(&Value::Varchar("abcde".into()), Some(bpchar4)));

        // NAME max 63 bytes.
        assert!(fits_declared(&Value::Varchar("a".repeat(63)), Some(name)));
        assert!(!fits_declared(&Value::Varchar("a".repeat(64)), Some(name)));

        // Unknown declared OID rejects varchar.
        assert!(!fits_declared(&Value::Varchar("x".into()), Some(other)));
    }

    #[test]
    fn widens_and_unzoned_rules() {
        assert!(widens(&LogicalType::Integer, &LogicalType::BigInt));
        assert!(widens(&LogicalType::BigInt, &LogicalType::SmallInt));
        assert!(widens(&LogicalType::Integer, &LogicalType::Double));
        assert!(widens(&LogicalType::Float, &LogicalType::Double));
        assert!(!widens(&LogicalType::Double, &LogicalType::Float));
        assert!(!widens(&LogicalType::Varchar, &LogicalType::Integer));
        assert!(!widens(&LogicalType::Integer, &LogicalType::Float));

        assert!(unzoned(&LogicalType::Integer));
        assert!(unzoned(&LogicalType::Timestamp));
        assert!(unzoned(&LogicalType::TimeTz));
        assert!(unzoned(&LogicalType::Varchar));
        assert!(!unzoned(&LogicalType::TimestampTz));
        assert!(!unzoned(&LogicalType::List(Box::new(LogicalType::Integer))));
        assert!(!unzoned(&LogicalType::Decimal { width: 10, scale: 2 }));
    }

    #[test]
    fn shifted_integers_decimals_and_nulls() {
        // Integer add/sub and overflow.
        assert_eq!(
            shifted(&Value::Integer(10), &Value::Integer(5), false, &LogicalType::Integer),
            Some(Value::Integer(15))
        );
        assert_eq!(
            shifted(&Value::Integer(10), &Value::Integer(15), true, &LogicalType::Integer),
            Some(Value::Integer(-5))
        );
        assert_eq!(
            shifted(&Value::Integer(i32::MAX), &Value::Integer(1), false, &LogicalType::Integer),
            None
        );
        assert_eq!(
            shifted(
                &Value::Integer(1),
                &Value::BigInt(i64::from(i32::MAX) + 1),
                false,
                &LogicalType::Integer
            ),
            None
        );

        // BigInt add/sub and overflow.
        assert_eq!(
            shifted(&Value::BigInt(100), &Value::Integer(25), false, &LogicalType::BigInt),
            Some(Value::BigInt(125))
        );
        assert_eq!(
            shifted(&Value::BigInt(i64::MAX), &Value::Integer(1), false, &LogicalType::BigInt),
            None
        );

        // Decimal exact add/sub, integer delta, scale mismatch, and overflow.
        let dec = LogicalType::Decimal { width: 5, scale: 2 };
        let was = Value::Decimal { unscaled: 1234, width: 5, scale: 2 };
        let by_dec = Value::Decimal { unscaled: 5, width: 5, scale: 1 };
        assert_eq!(
            shifted(&was, &by_dec, false, &dec),
            Some(Value::Decimal { unscaled: 1284, width: 5, scale: 2 })
        );
        assert_eq!(
            shifted(&was, &Value::Integer(2), true, &dec),
            Some(Value::Decimal { unscaled: 1034, width: 5, scale: 2 })
        );
        // Scale > column scale requires rounding -> None.
        let finer = Value::Decimal { unscaled: 1, width: 5, scale: 3 };
        assert_eq!(shifted(&was, &finer, false, &dec), None);
        // Exceeds width (10^5 = 100000) -> None.
        assert_eq!(shifted(&was, &Value::Integer(990), false, &dec), None);

        // Null propagation for supported types only.
        assert_eq!(
            shifted(&Value::Null, &Value::Integer(1), false, &LogicalType::Integer),
            Some(Value::Null)
        );
        assert_eq!(
            shifted(&Value::Integer(1), &Value::Null, false, &dec),
            Some(Value::Null)
        );
        assert_eq!(
            shifted(&Value::Null, &Value::Varchar("x".into()), false, &LogicalType::Varchar),
            None
        );
    }

    #[test]
    fn quoted_text_parsing() {
        assert_eq!(quoted_text("'hello'"), Some("hello".into()));
        assert_eq!(quoted_text("''"), Some(String::new()));
        assert_eq!(quoted_text("'it''s ok'"), Some("it's ok".into()));
        assert_eq!(quoted_text("''''"), Some("'".into()));
        assert_eq!(quoted_text("unquoted"), None);
        assert_eq!(quoted_text("'unterminated"), None);
        assert_eq!(quoted_text("'bad'quote'"), None);
    }

    #[test]
    fn keys_fit_coerce_value_and_row_matches_as_given() {
        let fields = vec![
            Field::required("id", LogicalType::BigInt),
            Field::new("code", LogicalType::Varchar),
        ];
        let bpchar3 = DeclaredType { oid: 1042, typmod: 7 }; // max 3
        let declared = |at: usize| (at == 1).then_some(bpchar3);

        assert!(keys_fit(&fields, declared, &[0, 1], &[Value::BigInt(1), Value::Varchar("ab".into())]));
        assert!(!keys_fit(&fields, declared, &[0, 1], &[Value::BigInt(1), Value::Varchar("ab ".into())]));
        assert!(!keys_fit(&fields, declared, &[99], &[Value::BigInt(1)]));

        // coerce_value: null, exact match, widening, narrowing overflow, and declared rejection.
        assert_eq!(coerce_value(&Value::Null, &LogicalType::Integer, None), Some(Value::Null));
        assert_eq!(
            coerce_value(&Value::Integer(7), &LogicalType::Integer, None),
            Some(Value::Integer(7))
        );
        assert_eq!(
            coerce_value(&Value::Integer(7), &LogicalType::BigInt, None),
            Some(Value::BigInt(7))
        );
        assert_eq!(
            coerce_value(&Value::BigInt(i64::MAX), &LogicalType::SmallInt, None),
            None
        );
        assert_eq!(
            coerce_value(&Value::Varchar("abcd".into()), &LogicalType::Varchar, Some(bpchar3)),
            None
        );
        assert_eq!(
            coerce_value(&Value::Varchar("123".into()), &LogicalType::Integer, None),
            None
        );

        // row_matches_as_given
        assert!(row_matches_as_given(
            &fields,
            declared,
            &[0, 1],
            &[Value::BigInt(1), Value::Null]
        ));
        // Null in NOT NULL column -> false.
        assert!(!row_matches_as_given(
            &fields,
            declared,
            &[0, 1],
            &[Value::Null, Value::Varchar("ok".into())]
        ));
        // Wrong target order -> false.
        assert!(!row_matches_as_given(
            &fields,
            declared,
            &[1, 0],
            &[Value::BigInt(1), Value::Varchar("ok".into())]
        ));
        // Needs widening (Integer for BigInt column) -> false (cannot use as_given).
        assert!(!row_matches_as_given(
            &fields,
            declared,
            &[0, 1],
            &[Value::Integer(1), Value::Varchar("ok".into())]
        ));
        // Fails declared type -> false.
        assert!(!row_matches_as_given(
            &fields,
            declared,
            &[0, 1],
            &[Value::BigInt(1), Value::Varchar("abcd".into())]
        ));
    }

    #[test]
    fn format_direct_plan_matches_explain_strings() {
        assert_eq!(
            format_direct_plan(DirectPlanShape::Point {
                table: "users",
                key_columns: &["tenant_id", "id"],
            }),
            "POINT Lookup users(tenant_id, id)"
        );
        assert_eq!(
            format_direct_plan(DirectPlanShape::Range { table: "orders", key_columns: &["id"] }),
            "Range orders(id)"
        );
        assert_eq!(
            format_direct_plan(DirectPlanShape::Prefix {
                table: "events",
                key_columns: &["org_id", "ts"],
            }),
            "Range events(org_id, ts)"
        );
        assert_eq!(
            format_direct_plan(DirectPlanShape::Insert { table: "users", row_count: 1 }),
            "InsertOne users"
        );
        assert_eq!(
            format_direct_plan(DirectPlanShape::Insert { table: "users", row_count: 3 }),
            "InsertRows users"
        );
        assert_eq!(
            format_direct_plan(DirectPlanShape::Delete { table: "users", key_columns: &["id"] }),
            "DeleteOne users(id)"
        );
        assert_eq!(
            format_direct_plan(DirectPlanShape::Update {
                table: "accounts",
                key_columns: &["id"],
                set_columns: &["balance", "updated_at"],
                delta: false,
            }),
            "UpdateOne accounts(id) SET balance, updated_at"
        );
        assert_eq!(
            format_direct_plan(DirectPlanShape::Update {
                table: "accounts",
                key_columns: &["id"],
                set_columns: &["balance"],
                delta: true,
            }),
            "DeltaOne accounts(id) SET balance"
        );
        assert_eq!(
            format_direct_plan(DirectPlanShape::Upsert {
                table: "kv",
                key_columns: &["k1", "k2"],
            }),
            "Upsert kv(k1, k2)"
        );
    }
}
