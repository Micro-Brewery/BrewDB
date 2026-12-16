//! Direct keyed target resolution, `EXPLAIN` plan formatting, value/row coercion helpers, and
//! unified direct read/write execution shared across `brew-exec-vectorized`, `brew-exec-compiled`,
//! and `brew-engine`.

use std::fmt;
use std::sync::Arc;

use brew_catalog::{Catalog, DEFAULT_CATALOG, DETACHED, Entry, Identity, QualifiedName, TableMeta};
use brew_common::{DeclaredType, Field, LogicalType, Origin, Result, Value};
use brew_logical_planner::bind::{Bound, Parameters, Placeholders, Write};
use brew_logical_planner::direct::{
    Action, Change, Direct, Fill, FrontRead, Given, Item, Limit, Lookup, Pick, PointWrite,
    RANGE_ROWS, RangeRead, Set, Shape, Source, Target, Targets, Upsert,
};
use brew_logical_planner::{NodeRef, Plan};
use brew_storage::engine::TableStorage;
use brew_storage::{Point, PointLookup, Reach, RowStorage, RowStorageMut, Spot, TableResolver};
use brew_vector::{Chunk, Vector};

// ---------------------------------------------------------------------------
// Low-level storage lookup primitives & value/row coercion helpers
// ---------------------------------------------------------------------------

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

/// Builds a row of `items` in `table`'s column order, each value coerced to its column's type, or
/// returns `None` when a value is missing, would need more than a widening, or is a `NULL` for a
/// `NOT NULL` column.
#[must_use]
pub fn typed_row(
    items: &[Item],
    given: Given<'_>,
    targets: &[usize],
    table: &TableMeta,
) -> Option<Vec<Value>> {
    let fields = table.columns();
    let mut row = vec![Value::Null; fields.len()];
    for (item, &at) in items.iter().zip(targets) {
        let value = coerce_value(&given.value(item)?, &fields[at].ty, table.declared_type(at))?;
        if value.is_null() && fields[at].not_null {
            return None;
        }
        row[at] = value;
    }
    Some(row)
}

/// Returns the positional `given` slice directly when `direct` is a single-row positional insert
/// whose values already match `table`'s columns in order with no coercion or copying required.
#[must_use]
pub fn as_given<'a>(
    direct: &Direct,
    given: Given<'a>,
    targets: &[usize],
    table: &TableMeta,
) -> Option<&'a [Value]> {
    let Given::Positional(values) = given else { return None };
    let [items] = direct.rows.as_slice() else { return None };
    let positional = items.len() == targets.len()
        && items.iter().enumerate().all(
            |(column, item)| matches!(item, Item::Parameter(_, Some(place)) if *place == column),
        );
    (positional
        && row_matches_as_given(table.columns(), |at| table.declared_type(at), targets, values))
    .then_some(values)
}

/// Resolves the row limit of a [`Limit`] from a literal count or an integer/plain-digit parameter.
#[must_use]
pub fn rows_given(limit: &Limit, given: Given<'_>) -> Option<usize> {
    match limit {
        Limit::Rows(rows) => Some(*rows),
        Limit::Given(item) => match given.value(item)? {
            Value::Integer(rows) => usize::try_from(rows).ok(),
            Value::BigInt(rows) => usize::try_from(rows).ok(),
            // A driver that binds every parameter as text, which the plan casts. Only plain digits
            // here, so a text the cast reads some other way still goes to the plan.
            Value::Varchar(text) if text.bytes().all(|byte| byte.is_ascii_digit()) => {
                text.parse().ok()
            }
            _ => None,
        },
    }
}

/// Populates column defaults described by `fills` into every row of `rows`.
///
/// Each row advances a sequence counter once for [`Fill::Next`], and [`Fill::Now`] reads
/// `transaction_start` once (converting to local wall-clock microseconds via `local_micros` for
/// timezone-naive `TIMESTAMP` columns).
///
/// # Errors
/// Returns an error if a sequence counter overflows or casting a sequence value fails.
pub fn apply_fill_defaults(
    rows: &mut [Vec<Value>],
    fills: &[(usize, Fill)],
    table: &TableMeta,
    transaction_start: impl FnOnce() -> i64,
    local_micros: impl FnOnce(i64) -> i64,
) -> Result<()> {
    let fields = table.columns();
    let utc = std::cell::LazyCell::new(transaction_start);
    let local = std::cell::LazyCell::new(|| local_micros(*utc));
    for row in rows {
        for (at, fill) in fills {
            let ty = &fields[*at].ty;
            row[*at] = match fill {
                Fill::Value(value) => value.clone(),
                Fill::Next(counter) => {
                    let next = Value::BigInt(counter.next()?);
                    if *ty == LogicalType::BigInt {
                        next
                    } else {
                        brew_functions::common::cast::cast_value(&next, ty, false)?
                    }
                }
                Fill::Now => {
                    if *ty == LogicalType::Timestamp {
                        Value::Timestamp(*local)
                    } else {
                        Value::TimestampTz(*utc)
                    }
                }
            };
        }
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// Catalog & storage target resolution + EXPLAIN formatting
// ---------------------------------------------------------------------------

/// Resolves what the default expression `text` of column `at` puts in the column when it is one of
/// the fast-path defaults (a constant literal, `nextval('seq')`, or the transaction timestamp).
///
/// Returns `None` for any other default expression or a value that requires more than a widening
/// cast to fit the column, signaling fallback to the general bound plan.
#[must_use]
pub fn fill_of(
    catalog: &Catalog,
    path: &brew_catalog::SearchPath,
    table: &TableMeta,
    at: usize,
    text: &str,
) -> Option<Fill> {
    const TIMESTAMP: u32 = 1114;
    const TIMESTAMPTZ: u32 = 1184;
    let field = &table.columns()[at];
    let text = text.trim();
    let lower = text.to_ascii_lowercase();
    if matches!(lower.as_str(), "now()" | "current_timestamp" | "transaction_timestamp()") {
        if !matches!(field.ty, LogicalType::Timestamp | LogicalType::TimestampTz) {
            return None;
        }
        // The plan does not round to a precision below microseconds yet, so neither does this.
        let declared = table.declared_type(at);
        if declared.is_some_and(|declared| {
            !matches!(declared.oid, TIMESTAMP | TIMESTAMPTZ) || (0..6).contains(&declared.typmod)
        }) {
            return None;
        }
        return Some(Fill::Now);
    }
    if let Some(sequence) = lower
        .strip_prefix("nextval('")
        .and_then(|rest| rest.strip_suffix("')").or_else(|| rest.strip_suffix("'::regclass)")))
    {
        let integer =
            matches!(field.ty, LogicalType::SmallInt | LogicalType::Integer | LogicalType::BigInt);
        if sequence.contains(['\'', '"']) || !integer {
            return None;
        }
        let parts: Vec<&str> = sequence.split('.').collect();
        let resolved = catalog.resolve_sequence(path, &parts).ok()?;
        return Some(Fill::Next(catalog.sequence(&resolved).ok()?.counter().clone()));
    }
    let value = match lower.as_str() {
        "null" => Value::Null,
        "true" => Value::Boolean(true),
        "false" => Value::Boolean(false),
        _ if text.starts_with('\'') => Value::Varchar(quoted_text(text)?),
        _ => {
            let digits = text.strip_prefix('-').unwrap_or(text);
            if digits.is_empty() || !digits.bytes().all(|byte| byte.is_ascii_digit()) {
                return None;
            }
            match text.parse::<i32>() {
                Ok(value) => Value::Integer(value),
                Err(_) => Value::BigInt(text.parse().ok()?),
            }
        }
    };
    let value = coerce_value(&value, &field.ty, table.declared_type(at))?;
    if value.is_null() && field.not_null {
        return None;
    }
    Some(Fill::Value(value))
}

/// Resolves the table, key columns, projected output columns, and result metadata for a [`Lookup`],
/// returning `None` when any name is not a plain table, a qualifier does not match, or a column is
/// unknown or ambiguous.
#[must_use]
pub fn lookup_target(
    catalog: &Catalog,
    path: &brew_catalog::SearchPath,
    lookup: &Lookup,
) -> Option<Target> {
    let parts: Vec<&str> = lookup.name.iter().map(String::as_str).collect();
    let name = catalog.resolve(path, &parts).ok()?;
    if catalog.entry(&name).ok()? != Entry::Table {
        return None;
    }
    let table = catalog.table(&name).ok()?;
    let fields = table.columns();
    // A column is qualified by the alias when the table has one, and by its bare name otherwise.
    let qualifies = |qualifier: &[String]| match qualifier {
        [] => true,
        [one] => lookup.compare.same(one, lookup.alias.as_deref().unwrap_or(&name.table)),
        _ => false,
    };
    let column = |written: &[String]| {
        let (column, qualifier) = written.split_last()?;
        let at = lookup.compare.find(fields.iter().map(|field| field.name.as_str()), column)?;
        qualifies(qualifier).then_some(at)
    };
    let mut columns = Vec::new();
    let mut names = Vec::new();
    for pick in &lookup.picks {
        match pick {
            Pick::All(qualifier) => {
                if !qualifies(qualifier) {
                    return None;
                }
                columns.extend(0..fields.len());
                names.extend(fields.iter().map(|field| field.name.clone()));
            }
            Pick::Column(written, alias) => {
                let at = column(written)?;
                columns.push(at);
                names.push(alias.clone().unwrap_or_else(|| fields[at].name.clone()));
            }
        }
    }
    let key = lookup.equal.iter().map(|(written, _)| column(written)).collect::<Option<_>>()?;
    let types: Vec<LogicalType> = columns.iter().map(|&at| fields[at].ty.clone()).collect();
    let zoned = types.iter().any(|ty| !unzoned(ty));
    let oid = table.oid();
    let origins: Vec<Option<Origin>> = columns
        .iter()
        .map(|&at| {
            (oid != DETACHED).then(|| Origin::column(oid, at as u32, table.declared_type(at)))
        })
        .collect();
    Some(Target {
        name,
        key,
        columns,
        names: names.into(),
        types: types.into(),
        origins: origins.into(),
        zoned,
        sets: Vec::new(),
    })
}

/// Shared implementation for [`direct_targets`] and `DirectWriteEnv`-based target resolution.
fn direct_targets_with(
    catalog: &Catalog,
    path: &brew_catalog::SearchPath,
    has_row_storage: impl FnOnce(&QualifiedName) -> bool,
    direct: &Direct,
) -> Option<(QualifiedName, Targets)> {
    let parts: Vec<&str> = direct.name.iter().map(String::as_str).collect();
    let name = catalog.resolve(path, &parts).ok()?;
    if !name.catalog.eq_ignore_ascii_case(DEFAULT_CATALOG)
        || catalog.entry(&name).ok()? != Entry::Table
    {
        return None;
    }
    let table = catalog.table(&name).ok()?;
    // External (non-RowStorage) storages route through the statement writer path (`create_writer`).
    if !has_row_storage(&name) {
        return None;
    }
    if !table.checks().is_empty()
        || !table.foreign().is_empty()
        || table.clustering().is_some()
        || table.has_generated()
    {
        return None;
    }
    let fields = table.columns();
    let targets: Vec<usize> = if direct.columns.is_empty() {
        (0..fields.len()).collect()
    } else {
        let mut targets = Vec::with_capacity(direct.columns.len());
        for column in &direct.columns {
            let at = direct.compare.find(fields.iter().map(|field| field.name.as_str()), column)?;
            if targets.contains(&at) {
                return None;
            }
            targets.push(at);
        }
        targets
    };
    if direct.rows.first().is_none_or(|row| targets.len() != row.len()) {
        return None;
    }
    // A value for a `GENERATED ALWAYS` column is refused, which the plan does.
    if targets.iter().any(|&at| table.identity(at) == Some(Identity::Always)) {
        return None;
    }
    let mut fills = Vec::new();
    for at in (0..fields.len()).filter(|at| !targets.contains(at)) {
        if let Some(text) = table.default(at) {
            match fill_of(catalog, path, table, at, text)? {
                Fill::Value(Value::Null) => {}
                fill => fills.push((at, fill)),
            }
        }
    }
    // The list reads the table the statement names, under the name or the alias it gave.
    let returning = match &direct.returning {
        Some(list) => {
            let target = lookup_target(catalog, path, list)?;
            if target.name != name {
                return None;
            }
            Some(Arc::new(target))
        }
        None => None,
    };
    Some((name, Targets { at: targets, fills, returning }))
}

/// Resolves the table and target column mapping for a [`Direct`] insert, returning `None` when the
/// table is not a plain built-in row table, has unsupported constraints/clustering/generated
/// columns, repeats or omits a column in an unsupported way, or has an unrecognized default.
#[must_use]
pub fn direct_targets(
    catalog: &Catalog,
    path: &brew_catalog::SearchPath,
    resolver: &dyn TableResolver<'_>,
    direct: &Direct,
) -> Option<(QualifiedName, Targets)> {
    direct_targets_with(
        catalog,
        path,
        |name| {
            resolver
                .resolve_table(&name.catalog, &name.schema, &name.table)
                .ok()
                .and_then(TableStorage::row_storage)
                .is_some()
        },
        direct,
    )
}

/// Resolves the target table, key columns, and `SET` column indices for a [`PointWrite`], returning
/// `None` for attached-database tables, unknown columns, or `GENERATED ALWAYS` identity columns.
#[must_use]
pub fn point_write_target(
    catalog: &Catalog,
    path: &brew_catalog::SearchPath,
    write: &PointWrite,
) -> Option<Target> {
    let mut target = lookup_target(catalog, path, &write.lookup)?;
    if !target.name.catalog.eq_ignore_ascii_case(DEFAULT_CATALOG) {
        return None;
    }
    let table = catalog.table(&target.name).ok()?;
    let fields = table.columns();
    for (column, _) in &write.sets {
        let names = fields.iter().map(|field| field.name.as_str());
        let at = write.lookup.compare.find(names, column)?;
        // A `GENERATED ALWAYS` column is refused, which the plan does.
        if table.identity(at) == Some(Identity::Always) {
            return None;
        }
        target.sets.push(at);
    }
    Some(target)
}

/// Whether a keyed update to `target` can update the row in place: its `SET` columns touch no key
/// or index column, and the table has no check constraints, foreign keys (outgoing or incoming),
/// declared clustering order, or generated columns.
#[must_use]
pub fn writes_in_place(catalog: &Catalog, target: &Target) -> bool {
    let name = &target.name;
    let Ok(table) = catalog.table(name) else { return false };
    let touches = |columns: &[usize]| columns.iter().any(|column| target.sets.contains(column));
    !(table.guards().iter().any(|key| touches(&key.columns))
        || table.indexes().iter().any(|index| touches(&index.columns))
        || !table.checks().is_empty()
        || !table.foreign().is_empty()
        || table.clustering().is_some()
        || table.has_generated()
        || catalog.tables().any(|held| held.foreign().iter().any(|key| &key.table == name)))
}

/// Shared implementation for [`upsert_target`] and `DirectWriteEnv`-based upsert resolution.
fn upsert_target_with<'s>(
    catalog: &Catalog,
    path: &brew_catalog::SearchPath,
    row_storage: impl Fn(&QualifiedName) -> Option<&'s dyn RowStorage>,
    upsert: &Upsert,
) -> Option<(QualifiedName, Vec<usize>, Vec<usize>)> {
    let (name, targets) = direct_targets_with(
        catalog,
        path,
        |resolved| row_storage(resolved).is_some(),
        &upsert.insert,
    )?;
    if !targets.fills.is_empty() {
        return None;
    }
    let targets = targets.at;
    let table = catalog.table(&name).ok()?;
    let storage = row_storage(&name)?;
    let guards = table.guards();
    let [guard] = guards.as_slice() else { return None };
    if !upsert.key.is_empty() {
        let fields = table.columns();
        let mut named = upsert
            .key
            .iter()
            .map(|column| {
                upsert.insert.compare.find(fields.iter().map(|field| field.name.as_str()), column)
            })
            .collect::<Option<Vec<_>>>()?;
        named.sort_unstable();
        named.dedup();
        let mut held = guard.columns.clone();
        held.sort_unstable();
        if named != held {
            return None;
        }
    }
    // A name the table does not have is the binder's to refuse, whether or not a row is held.
    if let Action::Update(changes) = &upsert.action {
        let fields = table.columns();
        let known = |column: &str| {
            upsert
                .insert
                .compare
                .find(fields.iter().map(|field| field.name.as_str()), column)
                .is_some()
        };
        let named = changes.iter().all(|(column, change)| {
            let (Change::To(source) | Change::Add(source, _)) = change;
            known(column)
                && match source {
                    Source::Excluded(read) => known(read),
                    Source::Given(_) => true,
                }
        });
        if !named {
            return None;
        }
    }
    let pointed = catalog.tables().any(|held| held.foreign().iter().any(|key| key.table == name));
    // A `DO UPDATE` of a column of the key moves the row to another key, which is the plan's.
    let rekeys = match &upsert.action {
        Action::Update(changes) => changes.iter().any(|(column, _)| {
            guard
                .columns
                .iter()
                .any(|&at| upsert.insert.compare.same(&table.columns()[at].name, column))
        }),
        _ => false,
    };
    if pointed || rekeys || !storage.finds_by(&guard.columns) {
        return None;
    }
    Some((name, targets, guard.columns.clone()))
}

/// Resolves the table name, insert target columns, and single conflict key columns for an
/// [`Upsert`], returning `None` if the table is ineligible for direct keyed upsert.
#[must_use]
pub fn upsert_target(
    catalog: &Catalog,
    path: &brew_catalog::SearchPath,
    resolver: &dyn TableResolver<'_>,
    upsert: &Upsert,
) -> Option<(QualifiedName, Vec<usize>, Vec<usize>)> {
    upsert_target_with(
        catalog,
        path,
        |name| {
            resolver
                .resolve_table(&name.catalog, &name.schema, &name.table)
                .ok()
                .and_then(TableStorage::row_storage)
        },
        upsert,
    )
}

/// Computes the stable prepared-statement result column types (`duckdb_prepared_statements()`) by
/// binding `bind` with describing [`Parameters`].
///
/// Returns `Some(vec![LogicalType::BigInt])` for an `INSERT` with no `RETURNING`, `Some(types)` for
/// a table-free query or table-free `INSERT ... RETURNING` whose parameters all resolve and whose
/// expressions are not transaction-scoped (`now()`, `current_schema()`, etc.), and `None`
/// otherwise.
#[must_use]
pub fn result_types(
    names: &[String],
    bind: impl FnOnce(&Parameters) -> Result<Bound>,
) -> Option<Vec<LogicalType>> {
    let placeholders = Placeholders::new(names.iter().map(|name| (name.clone(), None)).collect());
    let parameters = Parameters::describing(placeholders.clone());
    let bound = bind(&parameters).ok()?;
    let reads = |plan: &Plan| {
        (0..plan.node_count())
            .filter_map(|at| NodeRef::try_from(at).ok())
            .any(|at| plan.node(at).catalog_scan().is_some())
    };
    match &bound {
        Bound::Query(plan) if !reads(plan) => {}
        Bound::Insert(insert) if insert.returning.is_none() => {
            return Some(vec![LogicalType::BigInt]);
        }
        Bound::Insert(insert)
            if matches!(insert.write, Write::Append) && !reads(&insert.source) => {}
        _ => return None,
    }
    let described = placeholders.described();
    let resolved = names.iter().all(|name| described.resolved.iter().any(|(held, _)| held == name));
    if described.per_transaction || !resolved {
        return None;
    }
    Some(described.fields?.into_iter().map(|field| field.ty).collect())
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

/// Formats the canonical direct `EXPLAIN` string for `shape` against `catalog` and `resolver`, or
/// returns `None` if `shape` is not currently eligible for the direct fast path.
///
/// Callers are responsible for enforcing database writability and transaction state (aborted or
/// read-only transactions) before invoking this function.
#[must_use]
pub fn direct_plan(
    catalog: &Catalog,
    path: &brew_catalog::SearchPath,
    resolver: &dyn TableResolver<'_>,
    shape: Shape<'_>,
) -> Option<String> {
    let key_names = |name: &QualifiedName, key: &[usize]| -> Option<Vec<&str>> {
        let fields = catalog.table(name).ok()?.columns();
        Some(key.iter().map(|&at| fields[at].name.as_str()).collect())
    };
    match shape {
        Shape::Insert(direct) => {
            let (name, _) = direct_targets(catalog, path, resolver, direct)?;
            Some(format_direct_plan(DirectPlanShape::Insert {
                table: &name.table,
                row_count: direct.rows.len(),
            }))
        }
        Shape::Lookup(lookup) => {
            let target = lookup_target(catalog, path, lookup)?;
            let table_storage = resolver
                .resolve_table(&target.name.catalog, &target.name.schema, &target.name.table)
                .ok()?;
            let finds = match table_storage.row_storage() {
                Some(storage) => storage.finds_by(&target.key),
                None => table_storage.point_lookup().is_some(),
            };
            if !finds {
                return None;
            }
            let key_columns = key_names(&target.name, &target.key)?;
            Some(format_direct_plan(DirectPlanShape::Point {
                table: &target.name.table,
                key_columns: &key_columns,
            }))
        }
        Shape::Write(write) if write.delete => {
            let target = point_write_target(catalog, path, write)?;
            let storage = resolver
                .resolve_table(&target.name.catalog, &target.name.schema, &target.name.table)
                .ok()?
                .row_storage()?;
            if !storage.finds_by(&target.key) || catalog.referenced(&target.name) {
                return None;
            }
            let key_columns = key_names(&target.name, &target.key)?;
            Some(format_direct_plan(DirectPlanShape::Delete {
                table: &target.name.table,
                key_columns: &key_columns,
            }))
        }
        Shape::Write(write) => {
            let target = point_write_target(catalog, path, write)?;
            let table = catalog.table(&target.name).ok()?;
            let storage = resolver
                .resolve_table(&target.name.catalog, &target.name.schema, &target.name.table)
                .ok()?
                .row_storage()?;
            if !storage.finds_by(&target.key) || !writes_in_place(catalog, &target) {
                return None;
            }
            let fields = table.columns();
            let set_columns: Vec<&str> =
                target.sets.iter().map(|&at| fields[at].name.as_str()).collect();
            let key_columns = key_names(&target.name, &target.key)?;
            // Every value added to what the column held, section 13.4's additive update.
            let delta = write.sets.iter().all(|(_, set)| matches!(set, Set::Add(..)));
            Some(format_direct_plan(DirectPlanShape::Update {
                table: &target.name.table,
                key_columns: &key_columns,
                set_columns: &set_columns,
                delta,
            }))
        }
        Shape::Range(range) => {
            let target = lookup_target(catalog, path, &range.lookup)?;
            let [key] = target.key.as_slice() else { return None };
            let storage = resolver
                .resolve_table(&target.name.catalog, &target.name.schema, &target.name.table)
                .ok()?
                .row_storage()?;
            if !storage.ranges_by(*key) {
                return None;
            }
            let key_columns = key_names(&target.name, &target.key)?;
            Some(format_direct_plan(DirectPlanShape::Range {
                table: &target.name.table,
                key_columns: &key_columns,
            }))
        }
        Shape::Front(front) => {
            let target = lookup_target(catalog, path, &front.lookup)?;
            let (front_cols, next) = target.key.split_at(front.equal);
            let storage = resolver
                .resolve_table(&target.name.catalog, &target.name.schema, &target.name.table)
                .ok()?
                .row_storage()?;
            if !storage.reads_front(front_cols, next.first().copied()) {
                return None;
            }
            let key_columns = key_names(&target.name, &target.key)?;
            Some(format_direct_plan(DirectPlanShape::Prefix {
                table: &target.name.table,
                key_columns: &key_columns,
            }))
        }
        Shape::Upsert(upsert) => {
            let (name, _, key) = upsert_target(catalog, path, resolver, upsert)?;
            let key_columns = key_names(&name, &key)?;
            Some(format_direct_plan(DirectPlanShape::Upsert {
                table: &name.table,
                key_columns: &key_columns,
            }))
        }
    }
}

// ---------------------------------------------------------------------------
// Unified Direct Read Execution
// ---------------------------------------------------------------------------

/// Serializable isolation (SSI) read footprint recorded for a direct keyed read or spot lookup.
#[derive(Debug, Clone)]
pub enum DirectReadNote {
    /// A single-key lookup against `(table_oid, table_name)` on columns `key` with `values`.
    Key {
        /// Catalog table OID.
        table_oid: i64,
        /// Resolved table name.
        table_name: QualifiedName,
        /// Key column indices in lookup order.
        key: Vec<usize>,
        /// Key values in lookup order.
        values: Vec<Value>,
    },
    /// A bounded range or prefix scan treated by SSI as reading the whole table.
    WholeTable {
        /// Catalog table OID.
        table_oid: i64,
        /// Resolved table name.
        table_name: QualifiedName,
    },
}

/// Result payload produced by [`run_read`].
#[derive(Debug)]
pub struct DirectReadOutcome {
    /// Output chunks materialized by the direct lookup/scan.
    pub chunks: Vec<Chunk>,
    /// Output column names (zero-copy `Arc` shared with the cached [`Target`]).
    pub names: Arc<[String]>,
    /// Output column logical types (zero-copy `Arc` shared with the cached [`Target`]).
    pub types: Arc<[LogicalType]>,
    /// Output column table origins (zero-copy `Arc` shared with the cached [`Target`]).
    pub origins: Arc<[Option<Origin>]>,
    /// Whether any output column may carry a `TIMESTAMPTZ` requiring session formatting.
    pub zoned: bool,
    /// SSI read footprint to record for serializable transactions.
    pub note: DirectReadNote,
}

/// Runs a direct keyed read (`Shape::Lookup`, `Shape::Range`, or `Shape::Front`) against `catalog`
/// and `resolver`.
///
/// `default_descending` is evaluated lazily only when a `Range` or `Front` query omits an explicit
/// `ASC`/`DESC` direction, avoiding session-lock overhead on point lookups.
///
/// Returns `None` whenever the fast path declines (non-read shape, unresolved target, value
/// requiring full-plan coercion, range limit above [`RANGE_ROWS`], or storage unable to answer by
/// key), allowing the caller to fall back cleanly to general bind/plan/execute.
pub fn run_read<'a>(
    catalog: &Catalog,
    path: &brew_catalog::SearchPath,
    resolver: &dyn TableResolver<'a>,
    shape: Shape<'_>,
    given: Given<'_>,
    default_descending: impl FnOnce() -> bool,
) -> Option<Result<DirectReadOutcome>> {
    match shape {
        Shape::Lookup(lookup) => run_lookup(catalog, path, resolver, lookup, given),
        Shape::Range(range) => run_range(catalog, path, resolver, range, given, default_descending),
        Shape::Front(front) => run_front(catalog, path, resolver, front, given, default_descending),
        Shape::Insert(_) | Shape::Write(_) | Shape::Upsert(_) => None,
    }
}

fn cached_lookup_target(
    catalog: &Catalog,
    path: &brew_catalog::SearchPath,
    lookup: &Lookup,
) -> Option<Arc<Target>> {
    let naming = catalog.naming(path);
    match lookup.found.get(naming) {
        Some(target) => Some(target),
        None => {
            let target = Arc::new(lookup_target(catalog, path, lookup)?);
            lookup.found.keep(naming, Arc::clone(&target));
            Some(target)
        }
    }
}

fn run_lookup<'a>(
    catalog: &Catalog,
    path: &brew_catalog::SearchPath,
    resolver: &dyn TableResolver<'a>,
    lookup: &Lookup,
    given: Given<'_>,
) -> Option<Result<DirectReadOutcome>> {
    let values =
        lookup.equal.iter().map(|(_, item)| given.value(item)).collect::<Option<Vec<_>>>()?;
    let target = cached_lookup_target(catalog, path, lookup)?;
    let table = catalog.table(&target.name).ok()?;
    if !keys_fit(table.columns(), |at| table.declared_type(at), &target.key, &values) {
        return None;
    }
    let storage = resolver
        .resolve_table(&target.name.catalog, &target.name.schema, &target.name.table)
        .ok()?
        .point_lookup()?;
    let chunks = match execute_point(storage, &target.key, &values, &target.columns) {
        Ok(Some(chunks)) => chunks,
        Ok(None) => return None,
        Err(err) => return Some(Err(err)),
    };
    Some(Ok(DirectReadOutcome {
        chunks,
        names: Arc::clone(&target.names),
        types: Arc::clone(&target.types),
        origins: Arc::clone(&target.origins),
        zoned: target.zoned,
        note: DirectReadNote::Key {
            table_oid: table.oid(),
            table_name: target.name.clone(),
            key: target.key.clone(),
            values,
        },
    }))
}

fn run_range<'a>(
    catalog: &Catalog,
    path: &brew_catalog::SearchPath,
    resolver: &dyn TableResolver<'a>,
    range: &RangeRead,
    given: Given<'_>,
    default_descending: impl FnOnce() -> bool,
) -> Option<Result<DirectReadOutcome>> {
    let [(_, bound)] = range.lookup.equal.as_slice() else { return None };
    let bound = given.value(bound)?;
    let limit = rows_given(&range.limit, given)?;
    if limit > RANGE_ROWS {
        return None;
    }
    let descending = range.descending.unwrap_or_else(default_descending);
    let target = cached_lookup_target(catalog, path, &range.lookup)?;
    let table = catalog.table(&target.name).ok()?;
    let [key] = target.key.as_slice() else { return None };
    if !keys_fit(
        table.columns(),
        |at| table.declared_type(at),
        &target.key,
        std::slice::from_ref(&bound),
    ) {
        return None;
    }
    let storage = resolver
        .resolve_table(&target.name.catalog, &target.name.schema, &target.name.table)
        .ok()?
        .point_lookup()?;
    let reach = (range.reach, &bound);
    let chunks = match execute_range(storage, *key, reach, descending, limit, &target.columns) {
        Ok(Some(chunks)) => chunks,
        Ok(None) => return None,
        Err(err) => return Some(Err(err)),
    };
    Some(Ok(DirectReadOutcome {
        chunks,
        names: Arc::clone(&target.names),
        types: Arc::clone(&target.types),
        origins: Arc::clone(&target.origins),
        zoned: target.zoned,
        note: DirectReadNote::WholeTable {
            table_oid: table.oid(),
            table_name: target.name.clone(),
        },
    }))
}

fn run_front<'a>(
    catalog: &Catalog,
    path: &brew_catalog::SearchPath,
    resolver: &dyn TableResolver<'a>,
    front: &FrontRead,
    given: Given<'_>,
    default_descending: impl FnOnce() -> bool,
) -> Option<Result<DirectReadOutcome>> {
    let values =
        front.lookup.equal.iter().map(|(_, item)| given.value(item)).collect::<Option<Vec<_>>>()?;
    // With no `LIMIT` one row past the most read this way says there are too many.
    let (limit, most) = match &front.limit {
        Some(limit) => (rows_given(limit, given)?, RANGE_ROWS),
        None => (RANGE_ROWS + 1, RANGE_ROWS),
    };
    if front.limit.is_some() && limit > RANGE_ROWS {
        return None;
    }
    let descending = front.order.map(|order| order.unwrap_or_else(default_descending));
    let target = cached_lookup_target(catalog, path, &front.lookup)?;
    let table = catalog.table(&target.name).ok()?;
    let equal = front.equal;
    if equal > target.key.len() || equal > values.len() {
        return None;
    }
    // A value that the normalized form of its column does not hold as the column does, such
    // as a `char(n)` with trailing spaces, is left to the plan, as for a point read.
    if !keys_fit(table.columns(), |at| table.declared_type(at), &target.key, &values) {
        return None;
    }
    let storage = resolver
        .resolve_table(&target.name.catalog, &target.name.schema, &target.name.table)
        .ok()?
        .point_lookup()?;
    let next = target.key.get(equal).copied();
    let bound = front.reach.and_then(|reach| Some((next?, reach, values.get(equal)?)));
    let order = descending.and_then(|descending| Some((next?, descending)));
    let fronted = (&target.key[..equal], &values[..equal]);
    let chunks =
        match execute_prefix(storage, fronted, bound, order, (limit, most), &target.columns) {
            Ok(Some(chunks)) => chunks,
            Ok(None) => return None,
            Err(err) => return Some(Err(err)),
        };
    Some(Ok(DirectReadOutcome {
        chunks,
        names: Arc::clone(&target.names),
        types: Arc::clone(&target.types),
        origins: Arc::clone(&target.origins),
        zoned: target.zoned,
        note: DirectReadNote::WholeTable {
            table_oid: table.oid(),
            table_name: target.name.clone(),
        },
    }))
}

// ---------------------------------------------------------------------------
// Unified Direct Write Execution
// ---------------------------------------------------------------------------

/// `RETURNING` payload produced by a direct `INSERT ... RETURNING ...` write.
#[derive(Debug)]
pub struct DirectReturning {
    /// Materialized output chunks for the `RETURNING` projection.
    pub chunks: Vec<Chunk>,
    /// Output column names (zero-copy `Arc` shared with the cached [`Target`]).
    pub names: Arc<[String]>,
    /// Output column logical types (zero-copy `Arc` shared with the cached [`Target`]).
    pub types: Arc<[LogicalType]>,
    /// Output column table origins (zero-copy `Arc` shared with the cached [`Target`]).
    pub origins: Arc<[Option<Origin>]>,
    /// Whether any output column may carry a `TIMESTAMPTZ` requiring session formatting.
    pub zoned: bool,
}

/// Outcome of a direct keyed write executed via [`run_write`].
#[derive(Debug)]
pub enum DirectWriteOutcome {
    /// A write returning an affected row count (no `RETURNING` clause).
    Changed {
        /// Number of rows inserted, updated, or deleted.
        rows: usize,
        /// Whether storage was actually mutated (false for no-op `DO NOTHING` or absent update /
        /// delete keys, which require no commit/WAL settlement).
        mutated: bool,
    },
    /// A direct `INSERT ... RETURNING` write yielding projected rows.
    Returning(DirectReturning),
}

impl DirectWriteOutcome {
    /// Whether this direct write mutated storage and therefore requires commit settlement.
    #[must_use]
    pub const fn mutated(&self) -> bool {
        match self {
            Self::Changed { mutated, .. } => *mutated,
            Self::Returning(_) => true,
        }
    }
}

/// WAL and transaction write-set effects emitted after a direct storage mutation succeeds.
#[derive(Debug)]
pub enum DirectWriteEffect {
    /// An existing row at `row_number` was updated in place (direct `UPDATE` or `UPSERT` conflict
    /// update/replace).
    UpdatedRow {
        /// Catalog table OID.
        table_oid: i64,
        /// Resolved table name.
        table_name: QualifiedName,
        /// Table column schema, populated when [`DirectWriteEnv::journals`] returned `true`.
        fields: Option<Vec<Field>>,
        /// Physical row number updated in place.
        row_number: u64,
        /// Full post-update single-row chunk image.
        image: Chunk,
    },
    /// An existing row at `row_number` was removed (direct `DELETE`).
    DeletedRow {
        /// Catalog table OID.
        table_oid: i64,
        /// Resolved table name.
        table_name: QualifiedName,
        /// Physical row number removed.
        row_number: u64,
        /// Table row count immediately before removal (for transaction rebase bookkeeping).
        previous_table_len: usize,
    },
}

/// Runtime hooks provided by the coordinating database engine (`brew-engine`) for [`run_write`].
pub trait DirectWriteEnv {
    /// Deliver typed rows to the shared physical Insert once direct binding succeeds.
    ///
    /// # Errors
    /// Propagates the original constraint or storage error without replay.
    fn insert(&mut self, name: &QualifiedName, rows: &[&[Value]]) -> Result<()>;

    /// Borrows the current transactional [`Catalog`].
    fn catalog(&self) -> &Catalog;

    /// Namespace of the executing statement, including any query override.
    fn search_path(&self) -> &brew_catalog::SearchPath;

    /// Borrows the read-only [`TableStorage`] registered for `name`.
    ///
    /// # Errors
    /// Returns a catalog error if the table does not exist or has no storage entry.
    fn table_storage(&self, name: &QualifiedName) -> Result<&dyn TableStorage>;

    /// Borrows the [`PointLookup`] capability for `name`, if supported by its storage.
    fn point_lookup(&self, name: &QualifiedName) -> Option<&dyn PointLookup> {
        self.table_storage(name).ok()?.point_lookup()
    }

    /// Whether the connection currently has an active read-write transaction open.
    fn transacting(&self) -> bool;

    /// Whether writes to `name` are staged into the write-ahead journal.
    fn journals(&self, name: &QualifiedName) -> bool;

    /// Worker thread count used for parallel row removal on direct deletes.
    fn workers(&self) -> usize {
        1
    }

    /// Populates omitted-column defaults (`fills`) into `rows` for table `name` (typically
    /// delegating to [`apply_fill_defaults`]).
    ///
    /// # Errors
    /// Returns an error if evaluating a default (such as advancing a sequence counter) fails.
    fn fill_defaults(
        &mut self,
        name: &QualifiedName,
        rows: &mut [Vec<Value>],
        fills: &[(usize, Fill)],
    ) -> Result<()>;

    /// Rejects rows whose uniqueness keys were committed to `name` by another transaction since
    /// the current transaction's snapshot.
    ///
    /// # Errors
    /// Returns a duplicate-key constraint error or storage read error if a conflict exists.
    fn refuse_row_keys_since(&self, name: &QualifiedName, rows: &[&[Value]]) -> Result<()>;

    /// Checks whether the row at `row_number` (out of `table_rows` rows in `name`) can be claimed
    /// for an in-place update or delete without conflicting with concurrent transactions, staging
    /// any resulting claim marks internally for commitment in [`Self::on_write_effect`].
    ///
    /// `updated_columns` is `Some((columns, all_additive))` for direct keyed `UPDATE`s and `None`
    /// for `DELETE` or `UPSERT` conflict updates.
    ///
    /// Returning `false` signals a conflict so [`run_write`] returns `None` and falls back to the
    /// general statement path (which handles wait-die lock waiting and conflict reporting).
    fn prepare_row_claim(
        &mut self,
        name: &QualifiedName,
        row_number: u64,
        table_rows: usize,
        delete: bool,
        updated_columns: Option<(&[usize], bool)>,
    ) -> bool {
        let _ = (name, row_number, table_rows, delete, updated_columns);
        true
    }

    /// Borrows `name`'s [`TableMeta`] and mutable [`RowStorageMut`] for appending, in-place
    /// patching, or removing rows while advancing catalog generation and preserving cached key
    /// placings.
    ///
    /// # Errors
    /// Returns any catalog, storage, or callback error.
    fn with_table_appending<T>(
        &mut self,
        name: &QualifiedName,
        f: impl FnOnce(&TableMeta, &mut dyn RowStorageMut) -> Result<T>,
    ) -> Result<T>;

    /// Records an SSI read note emitted by a direct spot lookup before mutation.
    fn on_read_note(&mut self, note: DirectReadNote) {
        let _ = note;
    }

    /// Records WAL, transaction write-set, and row-claim effects produced by a direct write that
    /// succeeded against storage.
    fn on_write_effect(&mut self, effect: DirectWriteEffect);
}

/// Runs a direct keyed write (`Shape::Insert`, `Shape::Write`, or `Shape::Upsert`) through `env`.
///
/// Callers must verify database writability, transaction state (not aborted / not read-only), and
/// trigger absence before invoking this function.
///
/// Returns `None` whenever the fast path declines (non-write shape, unresolved or ineligible
/// target, coercion outside direct rules, concurrent claim conflict requiring wait-die, or storage
/// unable to apply an in-place update), leaving the statement to fall back cleanly to full
/// bind/plan/execute.
pub fn run_write<E: DirectWriteEnv>(
    env: &mut E,
    shape: Shape<'_>,
    given: Given<'_>,
) -> Option<Result<DirectWriteOutcome>> {
    match shape {
        Shape::Insert(direct) => run_insert(env, direct, given),
        Shape::Write(write) if write.delete => run_delete(env, write, given),
        Shape::Write(write) => run_update(env, write, given),
        Shape::Upsert(upsert) => run_upsert(env, upsert, given),
        Shape::Lookup(_) | Shape::Range(_) | Shape::Front(_) => None,
    }
}

fn direct_targets_env<E: DirectWriteEnv>(
    env: &E,
    direct: &Direct,
) -> Option<(QualifiedName, Targets)> {
    direct_targets_with(
        env.catalog(),
        env.search_path(),
        |name| env.table_storage(name).ok().and_then(TableStorage::row_storage).is_some(),
        direct,
    )
}

fn upsert_target_env<E: DirectWriteEnv>(
    env: &E,
    upsert: &Upsert,
) -> Option<(QualifiedName, Vec<usize>, Vec<usize>)> {
    upsert_target_with(
        env.catalog(),
        env.search_path(),
        |name| env.table_storage(name).ok().and_then(TableStorage::row_storage),
        upsert,
    )
}

fn cached_point_write_target(
    catalog: &Catalog,
    path: &brew_catalog::SearchPath,
    write: &PointWrite,
) -> Option<Arc<Target>> {
    let naming = catalog.naming(path);
    match write.lookup.found.get(naming) {
        Some(target) => Some(target),
        None => {
            let target = Arc::new(point_write_target(catalog, path, write)?);
            write.lookup.found.keep(naming, Arc::clone(&target));
            Some(target)
        }
    }
}

fn run_insert<E: DirectWriteEnv>(
    env: &mut E,
    direct: &Direct,
    given: Given<'_>,
) -> Option<Result<DirectWriteOutcome>> {
    let (name, targets) = match direct.found.take(env.catalog().insert_stamp(env.search_path())) {
        Some(found) => found,
        None => direct_targets_env(env, direct)?,
    };
    let as_given_row = {
        let table = env.catalog().table(&name).ok()?;
        as_given(direct, given, &targets.at, table)
    };
    // The values as they were given are the row when there is one row with one for each column, in
    // order, and each is already its column's type, and then the table reads them where they are.
    // Anything else is gathered into rows of their own, which copies every value.
    let built: Vec<Vec<Value>>;
    let mut filled = Ok(());
    let rows: Vec<&[Value]> = match as_given_row {
        Some(values) => vec![values],
        None => {
            let mut typed = {
                let table = env.catalog().table(&name).ok()?;
                direct
                    .rows
                    .iter()
                    .map(|items| typed_row(items, given, &targets.at, table))
                    .collect::<Option<Vec<_>>>()?
            };
            // The defaults go in once every row is sure to go this way, so a statement that goes
            // to the plan after all has moved no sequence.
            if !targets.fills.is_empty() {
                filled = env.fill_defaults(&name, &mut typed, &targets.fills);
            }
            built = typed;
            built.iter().map(Vec::as_slice).collect()
        }
    };
    let result: Result<DirectWriteOutcome> = filled.and_then(|()| {
        let outcome: Result<DirectWriteOutcome> = match &targets.returning {
            Some(target) => {
                let chunks = returning_chunks(&target.columns, &target.types, &rows)?;
                Ok(DirectWriteOutcome::Returning(DirectReturning {
                    chunks,
                    names: Arc::clone(&target.names),
                    types: Arc::clone(&target.types),
                    origins: Arc::clone(&target.origins),
                    zoned: target.zoned,
                }))
            }
            None => Ok(DirectWriteOutcome::Changed { rows: rows.len(), mutated: true }),
        };
        let outcome = outcome?;
        env.insert(&name, &rows)?;
        Ok(outcome)
    });
    if result.is_ok() {
        direct.found.keep(env.catalog().insert_stamp(env.search_path()), name, targets);
    }
    Some(result)
}

fn run_upsert<E: DirectWriteEnv>(
    env: &mut E,
    upsert: &Upsert,
    given: Given<'_>,
) -> Option<Result<DirectWriteOutcome>> {
    let transacting = env.transacting();
    let (name, targets, key) = upsert_target_env(env, upsert)?;
    let [items] = upsert.insert.rows.as_slice() else { return None };
    let (row, values, spotted, oid, table_rows) = {
        let table = env.catalog().table(&name).ok()?;
        let storage = env.table_storage(&name).ok()?.row_storage()?;
        let fields = table.columns();
        let row = typed_row(items, given, &targets, table)?;
        if row.iter().zip(fields).any(|(value, field)| value.is_null() && field.not_null) {
            return None;
        }
        let values: Vec<Value> = key.iter().map(|&at| row[at].clone()).collect();
        let all: Vec<usize> = (0..fields.len()).collect();
        let spotted = execute_spot(storage, &key, &values, &all).ok()??;
        (row, values, spotted, table.oid(), storage.rows().len())
    };
    env.on_read_note(DirectReadNote::Key {
        table_oid: oid,
        table_name: name.clone(),
        key: key.clone(),
        values,
    });
    let Some((spot, held)) = spotted else {
        // Nobody holds the key, so the row goes in.
        if transacting {
            env.refuse_row_keys_since(&name, &[row.as_slice()]).ok()?;
        }
        return Some(
            env.insert(&name, &[&row])
                .map(|()| DirectWriteOutcome::Changed { rows: 1, mutated: true }),
        );
    };
    if matches!(upsert.action, Action::Nothing) {
        return Some(Ok(DirectWriteOutcome::Changed { rows: 0, mutated: false }));
    }
    let (sets, written, image, journal_fields) = {
        let table = env.catalog().table(&name).ok()?;
        let fields = table.columns();
        let column = |written: &str| {
            upsert.insert.compare.find(fields.iter().map(|field| field.name.as_str()), written)
        };
        let typed =
            |value: Value, at: usize| coerce_value(&value, &fields[at].ty, table.declared_type(at));
        let mut sets = Vec::new();
        let mut written = Vec::new();
        match &upsert.action {
            Action::Nothing => unreachable!("handled above"),
            Action::Replace => {
                for &at in &targets {
                    if key.contains(&at) {
                        // The key the row was found by, which the new row has to hold as it is.
                        let was = held.column(at).ok()?.try_value_at(0).ok()?;
                        if was != row[at] {
                            return None;
                        }
                        continue;
                    }
                    sets.push(at);
                    written.push(row[at].clone());
                }
            }
            Action::Update(changes) => {
                for (named, change) in changes {
                    let at = column(named)?;
                    let source = |source: &Source| match source {
                        Source::Given(item) => given.value(item),
                        Source::Excluded(named) => Some(row[column(named)?].clone()),
                    };
                    let value = match change {
                        Change::To(from) => typed(source(from)?, at)?,
                        Change::Add(by, minus) => {
                            let was = held.column(at).ok()?.try_value_at(0).ok()?;
                            shifted(&was, &source(by)?, *minus, &fields[at].ty)?
                        }
                    };
                    sets.push(at);
                    written.push(value);
                }
            }
        }
        if sets.iter().any(|at| key.contains(at))
            || sets.iter().zip(&written).any(|(&at, value)| value.is_null() && fields[at].not_null)
        {
            return None;
        }
        let mut columns = held.loosened().into_columns();
        for (&at, value) in sets.iter().zip(&written) {
            let ty = fields[at].ty.clone();
            columns[at] = Vector::from_values(ty, std::slice::from_ref(value)).ok()?;
        }
        let image = Chunk::with_rows(columns, 1).ok()?;
        let journal_fields = env.journals(&name).then(|| fields.to_vec());
        (sets, written, image, journal_fields)
    };
    if !env.prepare_row_claim(&name, spot.number, table_rows, false, None) {
        return None;
    }
    let applied = match env
        .with_table_appending(&name, |_, storage| storage.put_row(spot, &sets, &written, &image))
    {
        Ok(applied) => applied,
        Err(err) => return Some(Err(err)),
    };
    if !applied {
        return None;
    }
    env.on_write_effect(DirectWriteEffect::UpdatedRow {
        table_oid: oid,
        table_name: name,
        fields: journal_fields,
        row_number: spot.number,
        image,
    });
    Some(Ok(DirectWriteOutcome::Changed { rows: 1, mutated: true }))
}

fn run_update<E: DirectWriteEnv>(
    env: &mut E,
    write: &PointWrite,
    given: Given<'_>,
) -> Option<Result<DirectWriteOutcome>> {
    let keys =
        write.lookup.equal.iter().map(|(_, item)| given.value(item)).collect::<Option<Vec<_>>>()?;
    let target = cached_point_write_target(env.catalog(), env.search_path(), write)?;
    let name = &target.name;
    let sets = target.sets.as_slice();
    let (spotted, oid, table_rows) = {
        let table = env.catalog().table(name).ok()?;
        let storage = env.table_storage(name).ok()?.row_storage()?;
        if !writes_in_place(env.catalog(), &target)
            || !keys_fit(table.columns(), |at| table.declared_type(at), &target.key, &keys)
        {
            return None;
        }
        let spotted = execute_spot(storage, &target.key, &keys, &target.columns).ok()??;
        (spotted, table.oid(), storage.rows().len())
    };
    env.on_read_note(DirectReadNote::Key {
        table_oid: oid,
        table_name: name.clone(),
        key: target.key.clone(),
        values: keys,
    });
    let Some((spot, row)) = spotted else {
        // No row holds the key, so nothing changes and there is nothing to commit.
        return Some(Ok(DirectWriteOutcome::Changed { rows: 0, mutated: false }));
    };
    let all_additive = write.sets.iter().all(|(_, set)| matches!(set, Set::Add(..)));
    if !env.prepare_row_claim(name, spot.number, table_rows, false, Some((sets, all_additive))) {
        return None;
    }
    let (values, image, journal_fields) = {
        let table = env.catalog().table(name).ok()?;
        let fields = table.columns();
        let mut values = Vec::with_capacity(sets.len());
        for ((_, set), &column) in write.sets.iter().zip(sets) {
            let ty = &fields[column].ty;
            let value = match set {
                Set::To(item) => {
                    coerce_value(&given.value(item)?, ty, table.declared_type(column))?
                }
                Set::Add(item, minus) => {
                    let was = row.column(column).ok()?.try_value_at(0).ok()?;
                    shifted(&was, &given.value(item)?, *minus, ty)?
                }
            };
            if value.is_null() && fields[column].not_null {
                return None;
            }
            values.push(value);
        }
        let mut columns = row.loosened().into_columns();
        for (&column, value) in sets.iter().zip(&values) {
            let ty = fields[column].ty.clone();
            columns[column] = Vector::from_values(ty, std::slice::from_ref(value)).ok()?;
        }
        let image = Chunk::with_rows(columns, 1).ok()?;
        let journal_fields = env.journals(name).then(|| fields.to_vec());
        (values, image, journal_fields)
    };
    let applied = match env
        .with_table_appending(name, |_, storage| storage.put_row(spot, sets, &values, &image))
    {
        Ok(applied) => applied,
        Err(err) => return Some(Err(err)),
    };
    if !applied {
        return None;
    }
    env.on_write_effect(DirectWriteEffect::UpdatedRow {
        table_oid: oid,
        table_name: name.clone(),
        fields: journal_fields,
        row_number: spot.number,
        image,
    });
    Some(Ok(DirectWriteOutcome::Changed { rows: 1, mutated: true }))
}

fn run_delete<E: DirectWriteEnv>(
    env: &mut E,
    write: &PointWrite,
    given: Given<'_>,
) -> Option<Result<DirectWriteOutcome>> {
    let keys =
        write.lookup.equal.iter().map(|(_, item)| given.value(item)).collect::<Option<Vec<_>>>()?;
    let target = cached_point_write_target(env.catalog(), env.search_path(), write)?;
    let name = &target.name;
    if env.catalog().referenced(name) {
        return None;
    }
    let (spotted, oid, len) = {
        let table = env.catalog().table(name).ok()?;
        let storage = env.table_storage(name).ok()?.row_storage()?;
        if !keys_fit(table.columns(), |at| table.declared_type(at), &target.key, &keys) {
            return None;
        }
        let spotted = execute_spot(storage, &target.key, &keys, &target.key).ok()??;
        (spotted, table.oid(), storage.rows().len())
    };
    env.on_read_note(DirectReadNote::Key {
        table_oid: oid,
        table_name: name.clone(),
        key: target.key.clone(),
        values: keys,
    });
    let Some((spot, _)) = spotted else {
        return Some(Ok(DirectWriteOutcome::Changed { rows: 0, mutated: false }));
    };
    if !env.prepare_row_claim(name, spot.number, len, true, None) {
        return None;
    }
    let workers = env.workers();
    if let Err(err) =
        env.with_table_appending(name, |_, storage| storage.remove_rows(&[spot.number], workers))
    {
        return Some(Err(err));
    }
    env.on_write_effect(DirectWriteEffect::DeletedRow {
        table_oid: oid,
        table_name: name.clone(),
        row_number: spot.number,
        previous_table_len: len,
    });
    Some(Ok(DirectWriteOutcome::Changed { rows: 1, mutated: true }))
}

#[cfg(test)]
mod tests {
    use std::any::Any;
    use std::collections::BTreeMap;

    use brew_catalog::Key;
    use brew_common::sequence::{Counter, Options as SeqOptions};
    use brew_common::{Clustering, Error, IdentifierCompare};
    use brew_logical_planner::direct::{Found, Resolved};
    use brew_storage::engine::{TableWriter, TxnContext};
    use brew_storage::key_set::{KeySpec, Seen};
    use brew_storage::memory::MemoryTable;
    use brew_storage::persisted::{ColumnarSnapshot, Constraints, StoredPart};
    use brew_storage::rows::RowAccess;
    use brew_storage::table_scanner::{
        ScanCapabilities, ScanRequest, TableScanner, TableStatistics,
    };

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
                    2 => {
                        Vector::from_values(LogicalType::Varchar, &[Value::Varchar(row.2.clone())])?
                    }
                    _ => unreachable!("invalid column {col}"),
                };
                vectors.push(vec);
            }
            Chunk::new(vectors)
        }
    }

    impl PointLookup for StubLookup {
        fn point(
            &self,
            key: &[usize],
            values: &[Value],
            columns: &[usize],
        ) -> Result<Option<Point>> {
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
            let Some((idx, row)) = self.rows.iter().enumerate().find(|(_, r)| r.0 == *target)
            else {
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

    // -----------------------------------------------------------------------
    // Mock RowStorage + DirectWriteEnv for end-to-end direct_exec tests
    // -----------------------------------------------------------------------

    #[derive(Debug)]
    struct EmptyStats;
    impl TableStatistics for EmptyStats {
        fn row_count(&self) -> Option<brew_common::Stat<u64>> {
            None
        }
        fn column_statistics(
            &self,
            _column: &str,
        ) -> Option<brew_storage::table_scanner::ColumnStatistics> {
            None
        }
    }

    #[derive(Debug)]
    struct MockRowStorage {
        table_name: String,
        schema: Vec<Field>,
        rows: Vec<Vec<Value>>,
        mem: MemoryTable,
        guards: Vec<KeySpec>,
        indexes: Vec<Vec<usize>>,
        stats: EmptyStats,
        allow_put_row: bool,
    }

    impl MockRowStorage {
        fn new(
            name: &str,
            schema: Vec<Field>,
            guards: Vec<KeySpec>,
            indexes: Vec<Vec<usize>>,
        ) -> Self {
            let types = schema.iter().map(|f| f.ty.clone()).collect();
            Self {
                table_name: name.to_string(),
                schema,
                rows: Vec::new(),
                mem: MemoryTable::new(types),
                guards,
                indexes,
                stats: EmptyStats,
                allow_put_row: true,
            }
        }

        fn sync_mem(&mut self) {
            let types: Vec<LogicalType> = self.schema.iter().map(|f| f.ty.clone()).collect();
            let mut mem = MemoryTable::new(types);
            if !self.rows.is_empty() {
                let vectors: Vec<Vector> = self
                    .schema
                    .iter()
                    .enumerate()
                    .map(|(c, f)| {
                        let vals: Vec<Value> = self.rows.iter().map(|r| r[c].clone()).collect();
                        Vector::from_values(f.ty.clone(), &vals).expect("valid vector")
                    })
                    .collect();
                mem.append(Chunk::new(vectors).expect("valid chunk")).expect("append");
            }
            self.mem = mem;
        }

        fn project_row(&self, row: &[Value], columns: &[usize]) -> Result<Chunk> {
            let vectors = columns
                .iter()
                .map(|&col| {
                    Vector::from_values(
                        self.schema[col].ty.clone(),
                        std::slice::from_ref(&row[col]),
                    )
                })
                .collect::<Result<Vec<_>>>()?;
            Chunk::new(vectors)
        }
    }

    fn cmp_value(a: &Value, b: &Value) -> Option<std::cmp::Ordering> {
        match (a, b) {
            (Value::Integer(x), Value::Integer(y)) => Some(x.cmp(y)),
            (Value::BigInt(x), Value::BigInt(y)) => Some(x.cmp(y)),
            (Value::Varchar(x), Value::Varchar(y)) => Some(x.cmp(y)),
            _ => None,
        }
    }

    impl PointLookup for MockRowStorage {
        fn point(
            &self,
            key: &[usize],
            values: &[Value],
            columns: &[usize],
        ) -> Result<Option<Point>> {
            if !self.finds_by(key) {
                return Ok(None);
            }
            let found = self
                .rows
                .iter()
                .find(|row| key.iter().zip(values).all(|(&col, val)| &row[col] == val));
            match found {
                Some(row) => Ok(Some(Point::Found(self.project_row(row, columns)?))),
                None => Ok(Some(Point::Absent)),
            }
        }

        fn range(
            &self,
            key: usize,
            bound: (Reach, &Value),
            descending: bool,
            limit: usize,
            columns: &[usize],
        ) -> Result<Option<Vec<Chunk>>> {
            if !self.ranges_by(key) {
                return Ok(None);
            }
            let mut matched: Vec<&Vec<Value>> = self
                .rows
                .iter()
                .filter(|row| {
                    matches!(
                        (bound.0, cmp_value(&row[key], bound.1)),
                        (
                            Reach::AtLeast,
                            Some(std::cmp::Ordering::Greater | std::cmp::Ordering::Equal)
                        ) | (Reach::Above, Some(std::cmp::Ordering::Greater))
                            | (
                                Reach::AtMost,
                                Some(std::cmp::Ordering::Less | std::cmp::Ordering::Equal)
                            )
                            | (Reach::Below, Some(std::cmp::Ordering::Less))
                    )
                })
                .collect();
            matched
                .sort_by(|a, b| cmp_value(&a[key], &b[key]).unwrap_or(std::cmp::Ordering::Equal));
            if descending {
                matched.reverse();
            }
            matched.truncate(limit);
            let chunks = matched
                .into_iter()
                .map(|row| self.project_row(row, columns))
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
            let next = bound.map(|(c, _, _)| c).or_else(|| order.map(|(c, _)| c));
            if !self.reads_front(front.0, next) {
                return Ok(None);
            }
            let mut matched: Vec<&Vec<Value>> = self
                .rows
                .iter()
                .filter(|row| front.0.iter().zip(front.1).all(|(&c, v)| &row[c] == v))
                .filter(|row| match bound {
                    None => true,
                    Some((c, reach, val)) => matches!(
                        (reach, cmp_value(&row[c], val)),
                        (
                            Reach::AtLeast,
                            Some(std::cmp::Ordering::Greater | std::cmp::Ordering::Equal)
                        ) | (Reach::Above, Some(std::cmp::Ordering::Greater))
                            | (
                                Reach::AtMost,
                                Some(std::cmp::Ordering::Less | std::cmp::Ordering::Equal)
                            )
                            | (Reach::Below, Some(std::cmp::Ordering::Less))
                    ),
                })
                .collect();
            if let Some((c, desc)) = order {
                matched
                    .sort_by(|a, b| cmp_value(&a[c], &b[c]).unwrap_or(std::cmp::Ordering::Equal));
                if desc {
                    matched.reverse();
                }
            }
            matched.truncate(limit);
            let chunks = matched
                .into_iter()
                .map(|row| self.project_row(row, columns))
                .collect::<Result<Vec<_>>>()?;
            Ok(Some(chunks))
        }

        fn spot(
            &self,
            key: &[usize],
            values: &[Value],
            columns: &[usize],
        ) -> Result<Option<Option<(Spot, Chunk)>>> {
            if !self.finds_by(key) {
                return Ok(None);
            }
            let found = self
                .rows
                .iter()
                .enumerate()
                .find(|(_, row)| key.iter().zip(values).all(|(&col, val)| &row[col] == val));
            match found {
                Some((idx, row)) => Ok(Some(Some((
                    Spot { part: 0, place: idx as u32, number: idx as u64 },
                    self.project_row(row, columns)?,
                )))),
                None => Ok(Some(None)),
            }
        }
    }

    impl RowStorage for MockRowStorage {
        fn rows(&self) -> &dyn RowAccess {
            &self.mem
        }
        fn table_name(&self) -> &str {
            &self.table_name
        }
        fn columns(&self) -> &[Field] {
            &self.schema
        }
        fn revision(&self) -> u64 {
            0
        }
        fn frame(&self) -> u64 {
            0
        }
        fn placed(&self) -> u64 {
            0
        }
        fn drift(&self) -> usize {
            0
        }
        fn clustering(&self) -> Option<&Clustering> {
            None
        }
        fn clustering_is_stored(&self) -> bool {
            true
        }
        fn file_declares_clustering(&self) -> bool {
            true
        }
        fn declared_is_stored(&self, _columns: &[Field], _constraints: &Constraints) -> bool {
            true
        }
        fn stored_parts(&self, _column: usize) -> Result<Vec<StoredPart>> {
            Ok(Vec::new())
        }
        fn guards(&self) -> &[KeySpec] {
            &self.guards
        }
        fn non_unique_indexes(&self) -> &[Vec<usize>] {
            &self.indexes
        }
        fn takes_rows(&self) -> bool {
            false
        }
        fn point_keys(&self) -> Vec<&[usize]> {
            self.guards.iter().map(|g| g.columns.as_slice()).collect()
        }
        fn finds_by(&self, key: &[usize]) -> bool {
            self.guards.iter().any(|g| g.columns.as_slice() == key)
        }
        fn ranges_by(&self, key: usize) -> bool {
            self.guards.iter().any(|g| g.columns.as_slice() == [key])
        }
        fn reads_front(&self, front: &[usize], next: Option<usize>) -> bool {
            let matches_prefix = |cols: &[usize]| {
                cols.starts_with(front)
                    && next.is_none_or(|n| cols.get(front.len()).copied() == Some(n))
            };
            self.guards.iter().any(|g| matches_prefix(&g.columns))
                || self.indexes.iter().any(|idx| matches_prefix(idx))
        }
        fn patched_rows(&self, _: &[u64], _: &[usize], _: &[Chunk]) -> Result<Vec<Chunk>> {
            Err(Error::not_implemented("mock"))
        }
        fn validate_not_null(&self, _: usize) -> Result<()> {
            Ok(())
        }
        fn validate_new_key(&self, _: &[usize], _: bool) -> Result<()> {
            Ok(())
        }
        fn guard_seen(&self, _: usize) -> Result<Seen> {
            Err(Error::not_implemented("mock"))
        }
    }

    impl RowStorageMut for MockRowStorage {
        fn rows_mut(&mut self) -> &mut MemoryTable {
            &mut self.mem
        }
        fn append(&mut self, _: Chunk) -> Result<()> {
            Err(Error::not_implemented("mock"))
        }
        fn append_all(&mut self, _: Vec<Chunk>, _: usize) -> Result<()> {
            Err(Error::not_implemented("mock"))
        }
        fn append_committing(&mut self, _: Vec<Chunk>, _: usize) -> Result<()> {
            Err(Error::not_implemented("mock"))
        }
        fn append_row(&mut self, row: &[Value]) -> Result<()> {
            self.rows.push(row.to_vec());
            self.sync_mem();
            Ok(())
        }
        fn append_rows(&mut self, rows: &[Vec<Value>]) -> Result<()> {
            self.rows.extend(rows.iter().cloned());
            self.sync_mem();
            Ok(())
        }
        fn put_row(
            &mut self,
            spot: Spot,
            targets: &[usize],
            values: &[Value],
            _row: &Chunk,
        ) -> Result<bool> {
            if !self.allow_put_row {
                return Ok(false);
            }
            let row = &mut self.rows[spot.number as usize];
            for (&col, val) in targets.iter().zip(values) {
                row[col] = val.clone();
            }
            self.sync_mem();
            Ok(true)
        }
        fn put_rows(&mut self, _: &[u64], _: &[Chunk]) -> Result<bool> {
            Ok(false)
        }
        fn take_rows(&mut self, _: &[u64]) -> Result<()> {
            Err(Error::not_implemented("mock"))
        }
        fn remove_rows(&mut self, numbers: &[u64], _workers: usize) -> Result<()> {
            for &n in numbers.iter().rev() {
                self.rows.remove(n as usize);
            }
            self.sync_mem();
            Ok(())
        }
        fn patch_rows(&mut self, _: &[u64], _: &[usize], _: &[Chunk]) -> Result<()> {
            Err(Error::not_implemented("mock"))
        }
        fn replace_all(&mut self, _: Vec<Chunk>, _: usize) -> Result<()> {
            Err(Error::not_implemented("mock"))
        }
        fn update_all(&mut self, _: Vec<Chunk>, _: usize) -> Result<()> {
            Err(Error::not_implemented("mock"))
        }
        fn stand_in(&mut self, _: Vec<Chunk>, _: usize) -> Result<Box<dyn RowAccess>> {
            Err(Error::not_implemented("mock"))
        }
        fn put_back(&mut self, _: Box<dyn RowAccess>) -> Result<()> {
            Ok(())
        }
        fn commit_snapshot(&mut self, _: Arc<dyn ColumnarSnapshot>) -> Result<()> {
            Err(Error::not_implemented("mock"))
        }
        fn rebind_snapshot(&mut self, _: Arc<dyn ColumnarSnapshot>) -> Result<()> {
            Err(Error::not_implemented("mock"))
        }
        fn refuse_keys_since(&mut self, _: &dyn RowStorage, _: &[Chunk]) -> Result<()> {
            Ok(())
        }
        fn settle_keys(&mut self) {}
        fn reset_seen(&mut self) {}
        fn materialize_if_persisted(&mut self, _: usize) -> Result<()> {
            Ok(())
        }
        fn set_drift(&mut self, _: usize) {}
        fn renumber_as(&mut self, _: u64) {}
        fn set_revision(&mut self, _: u64) {}
        fn set_name(&mut self, name: String) {
            self.table_name = name;
        }
        fn set_clustering(&mut self, _: Option<Clustering>) {}
        fn set_columns(&mut self, columns: Vec<Field>) {
            self.schema = columns;
        }
        fn sync_indexes(&mut self, guards: Vec<KeySpec>, non_unique: Vec<Vec<usize>>) {
            self.guards = guards;
            self.indexes = non_unique;
        }
        fn set_guards(
            &mut self,
            columns: Vec<Field>,
            guards: Vec<KeySpec>,
            non_unique: Vec<Vec<usize>>,
        ) -> Result<()> {
            self.schema = columns;
            self.guards = guards;
            self.indexes = non_unique;
            Ok(())
        }
        fn touch(&mut self, _: u64) {}
        fn touch_rows(&mut self, _: u64) {}
    }

    impl TableStorage for MockRowStorage {
        fn as_any(&self) -> &dyn Any {
            self
        }
        fn as_any_mut(&mut self) -> &mut dyn Any {
            self
        }
        fn backend_name(&self) -> &'static str {
            "mock"
        }
        fn schema(&self) -> &[Field] {
            &self.schema
        }
        fn revision(&self) -> u64 {
            0
        }
        fn statistics(&self) -> &dyn TableStatistics {
            &self.stats
        }
        fn capabilities(&self) -> ScanCapabilities {
            ScanCapabilities::default()
        }
        fn create_scanner(&self, _: &TxnContext, _: &ScanRequest) -> Result<Arc<dyn TableScanner>> {
            Err(Error::not_implemented("mock"))
        }
        fn create_writer(&self, _: &TxnContext) -> Result<Box<dyn TableWriter>> {
            Err(Error::not_implemented("mock"))
        }
        fn point_lookup(&self) -> Option<&dyn PointLookup> {
            Some(self)
        }
        fn row_storage(&self) -> Option<&dyn RowStorage> {
            Some(self)
        }
        fn row_storage_mut(&mut self) -> Option<&mut dyn RowStorageMut> {
            Some(self)
        }
    }

    #[derive(Debug)]
    struct MockEnv {
        catalog: Catalog,
        tables: BTreeMap<i64, MockRowStorage>,
        transacting: bool,
        journals: bool,
        allow_claim: bool,
        refuse_keys: bool,
        txn_start_utc: i64,
        read_notes: Vec<DirectReadNote>,
        effects: Vec<DirectWriteEffect>,
        last_claim_delta: Option<bool>,
    }

    impl MockEnv {
        fn new() -> Self {
            Self {
                catalog: Catalog::new(),
                tables: BTreeMap::new(),
                transacting: false,
                journals: false,
                allow_claim: true,
                refuse_keys: false,
                txn_start_utc: 1_700_000_000_000_000,
                read_notes: Vec::new(),
                effects: Vec::new(),
                last_claim_delta: None,
            }
        }

        fn add_table(
            &mut self,
            name: &str,
            fields: Vec<Field>,
            keys: Vec<Key>,
            indexes: Vec<Vec<usize>>,
        ) -> QualifiedName {
            let qname = QualifiedName::new(DEFAULT_CATALOG, "main", name);
            let mut meta = TableMeta::new(qname.clone(), fields.clone()).expect("meta");
            if !keys.is_empty() {
                meta.apply_keys_meta(keys.clone()).expect("keys");
            }
            let guards: Vec<KeySpec> = meta
                .guards()
                .into_iter()
                .map(|k| KeySpec { columns: k.columns, primary: k.primary })
                .collect();
            let storage = MockRowStorage::new(name, meta.columns().to_vec(), guards, indexes);
            let oid = self.catalog.insert_table_meta(meta).expect("insert meta");
            self.tables.insert(oid, storage);
            qname
        }
    }

    #[derive(Debug)]
    struct MockResolver<'a>(&'a MockEnv);

    impl<'a> TableResolver<'a> for MockResolver<'a> {
        fn resolve_table(
            &self,
            catalog: &str,
            schema: &str,
            table: &str,
        ) -> Result<&'a dyn TableStorage> {
            let oid = self.0.catalog.table(&QualifiedName::new(catalog, schema, table))?.oid();
            self.0
                .tables
                .get(&oid)
                .map(|s| s as &'a dyn TableStorage)
                .ok_or_else(|| Error::catalog("missing"))
        }

        fn share(&self) -> Arc<dyn TableResolver<'a> + 'a> {
            Arc::new(MockResolver(self.0))
        }
    }

    impl DirectWriteEnv for MockEnv {
        fn insert(&mut self, name: &QualifiedName, rows: &[&[Value]]) -> Result<()> {
            self.with_table_appending(name, |_, storage| {
                storage.append_rows(&rows.iter().map(|r| r.to_vec()).collect::<Vec<_>>())
            })
        }

        fn catalog(&self) -> &Catalog {
            &self.catalog
        }

        fn search_path(&self) -> &brew_catalog::SearchPath {
            &brew_catalog::search::EMPTY_PATH
        }

        fn table_storage(&self, name: &QualifiedName) -> Result<&dyn TableStorage> {
            let oid = self.catalog.table(name)?.oid();
            self.tables
                .get(&oid)
                .map(|s| s as &dyn TableStorage)
                .ok_or_else(|| Error::catalog("missing"))
        }

        fn transacting(&self) -> bool {
            self.transacting
        }

        fn journals(&self, _name: &QualifiedName) -> bool {
            self.journals
        }

        fn fill_defaults(
            &mut self,
            name: &QualifiedName,
            rows: &mut [Vec<Value>],
            fills: &[(usize, Fill)],
        ) -> Result<()> {
            let table = self.catalog.table(name)?;
            let start = self.txn_start_utc;
            apply_fill_defaults(rows, fills, table, || start, |utc| utc + 3_600_000_000)
        }

        fn refuse_row_keys_since(&self, _name: &QualifiedName, _rows: &[&[Value]]) -> Result<()> {
            if self.refuse_keys {
                Err(Error::constraint("duplicate key committed concurrently"))
            } else {
                Ok(())
            }
        }

        fn prepare_row_claim(
            &mut self,
            _name: &QualifiedName,
            _row_number: u64,
            _table_rows: usize,
            _delete: bool,
            updated_columns: Option<(&[usize], bool)>,
        ) -> bool {
            self.last_claim_delta = updated_columns.map(|(_, delta)| delta);
            self.allow_claim
        }

        fn with_table_appending<T>(
            &mut self,
            name: &QualifiedName,
            f: impl FnOnce(&TableMeta, &mut dyn RowStorageMut) -> Result<T>,
        ) -> Result<T> {
            let meta = self.catalog.table_appending(name)?;
            let oid = meta.oid();
            let storage = self.tables.get_mut(&oid).ok_or_else(|| Error::catalog("missing"))?;
            f(meta, storage)
        }

        fn on_read_note(&mut self, note: DirectReadNote) {
            self.read_notes.push(note);
        }

        fn on_write_effect(&mut self, effect: DirectWriteEffect) {
            self.effects.push(effect);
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

        assert!(
            execute_spot(&lookup, &[0], &[Value::Integer(99)], &[0]).unwrap().unwrap().is_none()
        );
    }

    #[test]
    fn returning_chunks_empty_and_projected() {
        let empty = returning_chunks(&[0], &[LogicalType::Integer], &[]).unwrap();
        assert!(empty.is_empty());

        let r0 = [Value::Integer(1), Value::Varchar("alice".into()), Value::BigInt(100)];
        let r1 = [Value::Integer(2), Value::Varchar("bob".into()), Value::BigInt(200)];
        let chunks =
            returning_chunks(&[2, 1], &[LogicalType::BigInt, LogicalType::Varchar], &[&r0, &r1])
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

        assert_eq!(
            shifted(&Value::BigInt(100), &Value::Integer(25), false, &LogicalType::BigInt),
            Some(Value::BigInt(125))
        );
        assert_eq!(
            shifted(&Value::BigInt(i64::MAX), &Value::Integer(1), false, &LogicalType::BigInt),
            None
        );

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
        let finer = Value::Decimal { unscaled: 1, width: 5, scale: 3 };
        assert_eq!(shifted(&was, &finer, false, &dec), None);
        assert_eq!(shifted(&was, &Value::Integer(990), false, &dec), None);

        assert_eq!(
            shifted(&Value::Null, &Value::Integer(1), false, &LogicalType::Integer),
            Some(Value::Null)
        );
        assert_eq!(shifted(&Value::Integer(1), &Value::Null, false, &dec), Some(Value::Null));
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

        assert!(keys_fit(
            &fields,
            declared,
            &[0, 1],
            &[Value::BigInt(1), Value::Varchar("ab".into())]
        ));
        assert!(!keys_fit(
            &fields,
            declared,
            &[0, 1],
            &[Value::BigInt(1), Value::Varchar("ab ".into())]
        ));
        assert!(!keys_fit(&fields, declared, &[99], &[Value::BigInt(1)]));

        assert_eq!(coerce_value(&Value::Null, &LogicalType::Integer, None), Some(Value::Null));
        assert_eq!(
            coerce_value(&Value::Integer(7), &LogicalType::Integer, None),
            Some(Value::Integer(7))
        );
        assert_eq!(
            coerce_value(&Value::Integer(7), &LogicalType::BigInt, None),
            Some(Value::BigInt(7))
        );
        assert_eq!(coerce_value(&Value::BigInt(i64::MAX), &LogicalType::SmallInt, None), None);
        assert_eq!(
            coerce_value(&Value::Varchar("abcd".into()), &LogicalType::Varchar, Some(bpchar3)),
            None
        );
        assert_eq!(coerce_value(&Value::Varchar("123".into()), &LogicalType::Integer, None), None);

        assert!(row_matches_as_given(&fields, declared, &[0, 1], &[Value::BigInt(1), Value::Null]));
        assert!(!row_matches_as_given(
            &fields,
            declared,
            &[0, 1],
            &[Value::Null, Value::Varchar("ok".into())]
        ));
        assert!(!row_matches_as_given(
            &fields,
            declared,
            &[1, 0],
            &[Value::BigInt(1), Value::Varchar("ok".into())]
        ));
        assert!(!row_matches_as_given(
            &fields,
            declared,
            &[0, 1],
            &[Value::Integer(1), Value::Varchar("ok".into())]
        ));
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
            format_direct_plan(DirectPlanShape::Upsert { table: "kv", key_columns: &["k1", "k2"] }),
            "Upsert kv(k1, k2)"
        );
    }

    #[test]
    fn direct_plan_and_read_execution_end_to_end() {
        let mut env = MockEnv::new();
        let qname = env.add_table(
            "items",
            vec![
                Field::required("id", LogicalType::BigInt),
                Field::new("grp", LogicalType::Integer),
                Field::new("name", LogicalType::Varchar),
            ],
            vec![Key { columns: vec![0], primary: true }],
            vec![vec![1, 0]],
        );
        let oid = env.catalog.table(&qname).unwrap().oid();
        env.tables
            .get_mut(&oid)
            .unwrap()
            .append_rows(&[
                vec![Value::BigInt(1), Value::Integer(10), Value::Varchar("a".into())],
                vec![Value::BigInt(2), Value::Integer(10), Value::Varchar("b".into())],
                vec![Value::BigInt(3), Value::Integer(20), Value::Varchar("c".into())],
            ])
            .unwrap();

        let resolver = MockResolver(&env);

        // Point Lookup plan + execution + SSI Key note + cache hit.
        let lookup = Lookup {
            name: vec!["items".into()],
            alias: Some("i".into()),
            picks: vec![Pick::Column(vec!["i".into(), "name".into()], Some("label".into()))],
            equal: vec![(vec!["i".into(), "id".into()], Item::Parameter("1".into(), Some(0)))],
            compare: IdentifierCompare::default(),
            found: Resolved::default(),
        };
        assert_eq!(
            direct_plan(&env.catalog, env.search_path(), &resolver, Shape::Lookup(&lookup))
                .as_deref(),
            Some("POINT Lookup items(id)")
        );
        let params = [Value::BigInt(2)];
        let outcome = run_read(
            &env.catalog,
            env.search_path(),
            &resolver,
            Shape::Lookup(&lookup),
            Given::Positional(&params),
            || panic!("lookup must not consult default_descending"),
        )
        .expect("taken")
        .expect("ok");
        assert_eq!(outcome.names.as_ref(), &["label"]);
        assert_eq!(outcome.chunks.len(), 1);
        assert_eq!(outcome.chunks[0].column(0).unwrap().value_at(0), Value::Varchar("b".into()));
        assert!(matches!(
            outcome.note,
            DirectReadNote::Key { table_oid, ref key, ref values, .. }
                if table_oid == oid && key == &[0] && values == &[Value::BigInt(2)]
        ));
        // Second execution reuses cached Resolved target.
        assert!(lookup.found.get(env.catalog().naming(env.search_path())).is_some());

        // Range Read plan + execution using default_descending = true.
        let range = RangeRead {
            lookup: Lookup {
                name: vec!["items".into()],
                alias: None,
                picks: vec![Pick::Column(vec!["name".into()], None)],
                equal: vec![(vec!["id".into()], Item::Parameter("1".into(), Some(0)))],
                compare: IdentifierCompare::default(),
                found: Resolved::default(),
            },
            reach: Reach::AtLeast,
            descending: None,
            limit: Limit::Given(Item::Parameter("2".into(), Some(1))),
        };
        assert_eq!(
            direct_plan(&env.catalog, env.search_path(), &resolver, Shape::Range(&range))
                .as_deref(),
            Some("Range items(id)")
        );
        let range_params = [Value::BigInt(2), Value::Integer(10)];
        let outcome = run_read(
            &env.catalog,
            env.search_path(),
            &resolver,
            Shape::Range(&range),
            Given::Positional(&range_params),
            || true,
        )
        .expect("taken")
        .expect("ok");
        let vals: Vec<Value> =
            outcome.chunks.iter().map(|c| c.column(0).unwrap().value_at(0)).collect();
        assert_eq!(vals, vec![Value::Varchar("c".into()), Value::Varchar("b".into())]);
        assert!(
            matches!(outcome.note, DirectReadNote::WholeTable { table_oid, .. } if table_oid == oid)
        );

        // Limit above RANGE_ROWS declines to fallback.
        let too_many = [Value::BigInt(1), Value::BigInt((RANGE_ROWS + 1) as i64)];
        assert!(
            run_read(
                &env.catalog,
                env.search_path(),
                &resolver,
                Shape::Range(&range),
                Given::Positional(&too_many),
                || false,
            )
            .is_none()
        );

        // Front/prefix scan over non-unique index (grp, id).
        let front = FrontRead {
            lookup: Lookup {
                name: vec!["items".into()],
                alias: None,
                picks: vec![Pick::Column(vec!["name".into()], None)],
                equal: vec![
                    (vec!["grp".into()], Item::Parameter("1".into(), Some(0))),
                    (vec!["id".into()], Item::Null),
                ],
                compare: IdentifierCompare::default(),
                found: Resolved::default(),
            },
            equal: 1,
            reach: None,
            order: Some(Some(true)),
            limit: Some(Limit::Rows(10)),
        };
        assert_eq!(
            direct_plan(&env.catalog, env.search_path(), &resolver, Shape::Front(&front))
                .as_deref(),
            Some("Range items(grp, id)")
        );
        let front_params = [Value::Integer(10)];
        let outcome = run_read(
            &env.catalog,
            env.search_path(),
            &resolver,
            Shape::Front(&front),
            Given::Positional(&front_params),
            || false,
        )
        .expect("taken")
        .expect("ok");
        let vals: Vec<Value> =
            outcome.chunks.iter().map(|c| c.column(0).unwrap().value_at(0)).collect();
        assert_eq!(vals, vec![Value::Varchar("b".into()), Value::Varchar("a".into())]);
    }

    #[test]
    fn direct_write_insert_defaults_returning_update_delete_and_upsert() {
        let mut env = MockEnv::new();
        let seq_name = QualifiedName::new(DEFAULT_CATALOG, "main", "items_id_seq");
        let counter = Counter::register(
            "items_id_seq",
            SeqOptions { increment: 1, min: 1, max: i64::MAX, start: 1, cycle: false },
        );
        env.catalog.create_sequence(seq_name, counter, false, false).unwrap();
        let qname = env.add_table(
            "items",
            vec![
                Field::required("id", LogicalType::BigInt),
                Field::new("qty", LogicalType::Integer),
                Field::new("ts", LogicalType::Timestamp),
            ],
            vec![Key { columns: vec![0], primary: true }],
            vec![],
        );
        {
            let meta = env.catalog.table_mut(&qname).unwrap();
            meta.set_defaults(vec![
                Some("nextval('items_id_seq')".into()),
                None,
                Some("now()".into()),
            ]);
        }
        env.journals = true;

        // 1. Direct INSERT omitting id (nextval) and ts (now()) with RETURNING id, qty.
        let insert = Direct {
            name: vec!["items".into()],
            columns: vec!["qty".into()],
            rows: vec![vec![Item::Parameter("1".into(), Some(0))]],
            returning: Some(Lookup {
                name: vec!["items".into()],
                alias: None,
                picks: vec![
                    Pick::Column(vec!["id".into()], None),
                    Pick::Column(vec!["qty".into()], None),
                ],
                equal: vec![],
                compare: IdentifierCompare::default(),
                found: Resolved::default(),
            }),
            compare: IdentifierCompare::default(),
            found: Found::default(),
        };
        assert_eq!(
            direct_plan(
                &env.catalog,
                env.search_path(),
                &MockResolver(&env),
                Shape::Insert(&insert)
            )
            .as_deref(),
            Some("InsertOne items")
        );
        let ins_vals = [Value::SmallInt(7)]; // widens SmallInt -> Integer
        let outcome = run_write(&mut env, Shape::Insert(&insert), Given::Positional(&ins_vals))
            .expect("taken")
            .expect("ok");
        assert!(outcome.mutated());
        let DirectWriteOutcome::Returning(ret) = outcome else { panic!("expected returning") };
        assert_eq!(ret.names.as_ref(), &["id", "qty"]);
        assert_eq!(ret.chunks[0].column(0).unwrap().value_at(0), Value::BigInt(1));
        assert_eq!(ret.chunks[0].column(1).unwrap().value_at(0), Value::Integer(7));
        assert_eq!(
            env.tables.values().next().unwrap().rows[0][2],
            Value::Timestamp(env.txn_start_utc + 3_600_000_000)
        );
        // Found cache is updated to post-append catalog generation.
        let stamp = env.catalog().insert_stamp(env.search_path());
        assert!(insert.found.take(stamp).is_some());

        // 2. Direct DeltaOne UPDATE (qty = qty + ? WHERE id = ?).
        let update = PointWrite {
            lookup: Lookup {
                name: vec!["items".into()],
                alias: None,
                picks: vec![Pick::All(vec![])],
                equal: vec![(vec!["id".into()], Item::Parameter("2".into(), Some(1)))],
                compare: IdentifierCompare::default(),
                found: Resolved::default(),
            },
            sets: vec![("qty".into(), Set::Add(Item::Parameter("1".into(), Some(0)), false))],
            delete: false,
        };
        assert_eq!(
            direct_plan(
                &env.catalog,
                env.search_path(),
                &MockResolver(&env),
                Shape::Write(&update)
            )
            .as_deref(),
            Some("DeltaOne items(id) SET qty")
        );
        let upd_vals = [Value::Integer(5), Value::BigInt(1)];
        let outcome = run_write(&mut env, Shape::Write(&update), Given::Positional(&upd_vals))
            .expect("taken")
            .expect("ok");
        assert!(matches!(outcome, DirectWriteOutcome::Changed { rows: 1, mutated: true }));
        assert_eq!(env.last_claim_delta, Some(true));
        assert!(matches!(
            env.effects.last(),
            Some(DirectWriteEffect::UpdatedRow { row_number: 0, .. })
        ));

        // Absent key update returns Changed { rows: 0, mutated: false }.
        let missing = [Value::Integer(5), Value::BigInt(999)];
        let outcome = run_write(&mut env, Shape::Write(&update), Given::Positional(&missing))
            .expect("taken")
            .expect("ok");
        assert!(matches!(outcome, DirectWriteOutcome::Changed { rows: 0, mutated: false }));

        // Claim conflict returns None (fallback to wait-die plan).
        env.allow_claim = false;
        assert!(run_write(&mut env, Shape::Write(&update), Given::Positional(&upd_vals)).is_none());
        env.allow_claim = true;

        // 3. Direct UPSERT (DO UPDATE SET qty = qty + excluded.qty).
        let upsert = Upsert {
            insert: Direct {
                name: vec!["items".into()],
                columns: vec!["id".into(), "qty".into(), "ts".into()],
                rows: vec![vec![
                    Item::Parameter("1".into(), Some(0)),
                    Item::Parameter("2".into(), Some(1)),
                    Item::Null,
                ]],
                returning: None,
                compare: IdentifierCompare::default(),
                found: Found::default(),
            },
            key: vec!["id".into()],
            action: Action::Update(vec![(
                "qty".into(),
                Change::Add(Source::Excluded("qty".into()), false),
            )]),
        };
        assert_eq!(
            direct_plan(
                &env.catalog,
                env.search_path(),
                &MockResolver(&env),
                Shape::Upsert(&upsert)
            )
            .as_deref(),
            Some("Upsert items(id)")
        );
        // Existing key 1 -> updates qty from 12 to 15.
        let ups_existing = [Value::BigInt(1), Value::Integer(3)];
        let outcome = run_write(&mut env, Shape::Upsert(&upsert), Given::Positional(&ups_existing))
            .expect("taken")
            .expect("ok");
        assert!(matches!(outcome, DirectWriteOutcome::Changed { rows: 1, mutated: true }));
        let oid = env.catalog.table(&qname).unwrap().oid();
        assert_eq!(env.tables[&oid].rows[0][1], Value::Integer(15));

        // New key 2 -> inserts row; if refuse_row_keys_since errors in txn, falls back (None).
        let ups_new = [Value::BigInt(2), Value::Integer(42)];
        env.transacting = true;
        env.refuse_keys = true;
        assert!(run_write(&mut env, Shape::Upsert(&upsert), Given::Positional(&ups_new)).is_none());
        env.refuse_keys = false;
        let outcome = run_write(&mut env, Shape::Upsert(&upsert), Given::Positional(&ups_new))
            .expect("taken")
            .expect("ok");
        assert!(matches!(outcome, DirectWriteOutcome::Changed { rows: 1, mutated: true }));
        assert_eq!(env.tables[&oid].rows.len(), 2);

        // 4. Direct DELETE by key.
        let delete = PointWrite {
            lookup: Lookup {
                name: vec!["items".into()],
                alias: None,
                picks: vec![Pick::All(vec![])],
                equal: vec![(vec!["id".into()], Item::Parameter("1".into(), Some(0)))],
                compare: IdentifierCompare::default(),
                found: Resolved::default(),
            },
            sets: vec![],
            delete: true,
        };
        assert_eq!(
            direct_plan(
                &env.catalog,
                env.search_path(),
                &MockResolver(&env),
                Shape::Write(&delete)
            )
            .as_deref(),
            Some("DeleteOne items(id)")
        );
        let del_vals = [Value::BigInt(2)];
        let outcome = run_write(&mut env, Shape::Write(&delete), Given::Positional(&del_vals))
            .expect("taken")
            .expect("ok");
        assert!(matches!(outcome, DirectWriteOutcome::Changed { rows: 1, mutated: true }));
        assert_eq!(env.tables[&oid].rows.len(), 1);
        assert!(matches!(
            env.effects.last(),
            Some(DirectWriteEffect::DeletedRow { row_number: 1, previous_table_len: 2, .. })
        ));
    }

    #[test]
    fn rows_given_and_fill_of_rules() {
        let vals = [Value::Integer(10), Value::Varchar("25".into()), Value::Varchar("bad".into())];
        let pos = Given::Positional(&vals);
        assert_eq!(rows_given(&Limit::Rows(5), pos), Some(5));
        assert_eq!(rows_given(&Limit::Given(Item::Parameter("1".into(), Some(0))), pos), Some(10));
        assert_eq!(rows_given(&Limit::Given(Item::Parameter("2".into(), Some(1))), pos), Some(25));
        assert_eq!(rows_given(&Limit::Given(Item::Parameter("3".into(), Some(2))), pos), None);

        let catalog = Catalog::new();
        let qname = QualifiedName::new(DEFAULT_CATALOG, "main", "t");
        let meta = TableMeta::new(
            qname,
            vec![
                Field::new("n", LogicalType::BigInt),
                Field::new("s", LogicalType::Varchar),
                Field::new("b", LogicalType::Boolean),
                Field::new("t", LogicalType::TimestampTz),
            ],
        )
        .unwrap();
        assert!(matches!(
            fill_of(&catalog, &brew_catalog::SearchPath::EMPTY, &meta, 0, "42"),
            Some(Fill::Value(Value::BigInt(42)))
        ));
        assert!(matches!(
            fill_of(&catalog, &brew_catalog::SearchPath::EMPTY, &meta, 1, "'a''b'"),
            Some(Fill::Value(Value::Varchar(ref s))) if s == "a'b"
        ));
        assert!(matches!(
            fill_of(&catalog, &brew_catalog::SearchPath::EMPTY, &meta, 2, "TRUE"),
            Some(Fill::Value(Value::Boolean(true)))
        ));
        assert!(matches!(
            fill_of(&catalog, &brew_catalog::SearchPath::EMPTY, &meta, 3, "CURRENT_TIMESTAMP"),
            Some(Fill::Now)
        ));
        assert!(
            fill_of(&catalog, &brew_catalog::SearchPath::EMPTY, &meta, 0, "random()").is_none()
        );
    }
}
