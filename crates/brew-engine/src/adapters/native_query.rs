//! Transitional native_query implementation; see README.md for removal owners.

use std::collections::BTreeMap;

use brew_common::{Error, LogicalType, Memory, Result, Value};
use brew_parser::ast::{self, Ast};
use brew_vector::{Chunk, Data, Vector};

use crate::result::QueryResult;

use crate::database::*;

/// Exact native bounds for a one-statement result, before CSV formatting.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NativeExtremaValues {
    /// Bounds for an integer column.
    Integer { low: i128, high: i128 },
    /// Day counts for a DATE column.
    Date { low: i32, high: i32 },
}

pub(crate) fn native_simple_identifier(text: &str) -> bool {
    let mut bytes = text.bytes();
    matches!(bytes.next(), Some(b'a'..=b'z' | b'A'..=b'Z' | b'_'))
        && bytes.all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
}

/// A bare name in a simple SQL shape cannot be one of the grammar's reserved words. The native
/// catalog also contains quoted names, so merely finding the name there is not syntax validation.
pub(crate) fn native_simple_unquoted_identifier(text: &str) -> bool {
    native_simple_identifier(text)
        && brew_parser::classes(brew_parser::lookup(text)) & brew_parser::RESERVED == 0
}

/// A deliberately small recognizer for a single unquoted AVG(column) statement. Anything with
/// another clause, expression, or quoting rule goes through the SQL parser instead.
pub(crate) fn native_simple_average_statement(sql: &str) -> Option<(&str, &str)> {
    let statement = sql.trim();
    let statement = statement.strip_suffix(';').unwrap_or(statement).trim_end();
    let mut words = statement.split_ascii_whitespace();
    let select = words.next()?;
    let aggregate = words.next()?;
    let from = words.next()?;
    let table = words.next()?;
    if words.next().is_some()
        || !select.eq_ignore_ascii_case("select")
        || !from.eq_ignore_ascii_case("from")
    {
        return None;
    }
    let prefix = aggregate.get(..4)?;
    if !prefix.eq_ignore_ascii_case("avg(") || !aggregate.ends_with(')') {
        return None;
    }
    let column = &aggregate[4..aggregate.len() - 1];
    (native_simple_identifier(column) && native_simple_identifier(table)).then_some((table, column))
}

/// Recognizes an unquoted count filtered by a nonzero integer column. Other SQL syntax goes
/// through the regular parser and executor.
pub(crate) fn native_simple_nonzero_statement(sql: &str) -> Option<(&str, &str)> {
    let statement = sql.trim();
    let statement = statement.strip_suffix(';').unwrap_or(statement).trim_end();
    let mut words = statement.split_ascii_whitespace();
    let select = words.next()?;
    let count = words.next()?;
    let from = words.next()?;
    let table = words.next()?;
    let where_keyword = words.next()?;
    let column = words.next()?;
    let comparison = words.next()?;
    let zero = words.next()?;
    (words.next().is_none()
        && select.eq_ignore_ascii_case("select")
        && count.eq_ignore_ascii_case("count(*)")
        && from.eq_ignore_ascii_case("from")
        && where_keyword.eq_ignore_ascii_case("where")
        && comparison == "<>"
        && zero == "0"
        && native_simple_unquoted_identifier(table)
        && native_simple_unquoted_identifier(column))
    .then_some((table, column))
}

/// Recognizes a single unquoted COUNT(DISTINCT column) without parsing a general SQL result.
pub(crate) fn native_simple_distinct_statement(sql: &str) -> Option<(&str, &str)> {
    let statement = sql.trim();
    let statement = statement.strip_suffix(';').unwrap_or(statement).trim_end();
    let mut words = statement.split_ascii_whitespace();
    let select = words.next()?;
    let aggregate = words.next()?;
    let column = words.next()?.strip_suffix(')')?;
    let from = words.next()?;
    let table = words.next()?;
    if words.next().is_some()
        || !select.eq_ignore_ascii_case("select")
        || !aggregate.eq_ignore_ascii_case("count(distinct")
        || !from.eq_ignore_ascii_case("from")
        || !native_simple_identifier(column)
        || !native_simple_identifier(table)
    {
        return None;
    }
    Some((table, column))
}

/// Recognizes one unquoted MIN and MAX of the same column, with no other SQL clauses.
pub(crate) fn native_simple_extrema_statement(sql: &str) -> Option<(&str, &str)> {
    let statement = sql.trim();
    let statement = statement.strip_suffix(';').unwrap_or(statement).trim_end();
    let mut words = statement.split_ascii_whitespace();
    let select = words.next()?;
    let minimum = words.next()?;
    let maximum = words.next()?;
    let from = words.next()?;
    let table = words.next()?;
    if words.next().is_some()
        || !select.eq_ignore_ascii_case("select")
        || !from.eq_ignore_ascii_case("from")
        || !native_simple_identifier(table)
    {
        return None;
    }
    let min_prefix = minimum.get(..4)?;
    let max_prefix = maximum.get(..4)?;
    if !min_prefix.eq_ignore_ascii_case("min(")
        || !max_prefix.eq_ignore_ascii_case("max(")
        || !minimum.ends_with("),")
        || !maximum.ends_with(')')
    {
        return None;
    }
    let column = &minimum[4..minimum.len() - 2];
    let other = &maximum[4..maximum.len() - 1];
    (native_simple_identifier(column) && column.eq_ignore_ascii_case(other))
        .then_some((table, column))
}

/// Recognizes an unquoted sum, count, and average of requested columns. The full SQL parser
/// handles forms with aliases, expressions, or clauses this small path does not understand.
pub(crate) fn native_simple_three_statement(sql: &str) -> Option<(&str, &str, &str)> {
    let statement = sql.trim();
    let statement = statement.strip_suffix(';').unwrap_or(statement).trim_end();
    let mut words = statement.split_ascii_whitespace();
    let select = words.next()?;
    let sum = words.next()?;
    let count = words.next()?;
    let average = words.next()?;
    let from = words.next()?;
    let table = words.next()?;
    if words.next().is_some()
        || !select.eq_ignore_ascii_case("select")
        || !sum.get(..4)?.eq_ignore_ascii_case("sum(")
        || !count.eq_ignore_ascii_case("count(*),")
        || !average.get(..4)?.eq_ignore_ascii_case("avg(")
        || !from.eq_ignore_ascii_case("from")
        || !native_simple_unquoted_identifier(table)
    {
        return None;
    }
    let sum_column = sum.strip_suffix("),")?.get(4..)?;
    let average_column = average.strip_suffix(')')?.get(4..)?;
    (native_simple_unquoted_identifier(sum_column)
        && native_simple_unquoted_identifier(average_column))
    .then_some((table, sum_column, average_column))
}

/// Recognizes a single numeric key grouped by its nonzero values. This only selects a runtime
/// column scan; the result is never read from stored frequency statistics.
pub(crate) fn native_simple_group_count_statement(sql: &str) -> Option<(&str, &str)> {
    let statement = sql.trim();
    let statement = statement.strip_suffix(';').unwrap_or(statement).trim_end();
    let mut words = statement.split_ascii_whitespace();
    let select = words.next()?;
    let key = words.next()?.strip_suffix(',')?;
    let count = words.next()?;
    let from = words.next()?;
    let table = words.next()?;
    let where_keyword = words.next()?;
    let filtered = words.next()?;
    let comparison = words.next()?;
    let zero = words.next()?;
    let group = words.next()?;
    let group_by = words.next()?;
    let grouped = words.next()?;
    let order = words.next()?;
    let order_by = words.next()?;
    let order_count = words.next()?;
    let descending = words.next()?;
    (words.next().is_none()
        && select.eq_ignore_ascii_case("select")
        && count.eq_ignore_ascii_case("count(*)")
        && from.eq_ignore_ascii_case("from")
        && where_keyword.eq_ignore_ascii_case("where")
        && comparison == "<>"
        && zero == "0"
        && group.eq_ignore_ascii_case("group")
        && group_by.eq_ignore_ascii_case("by")
        && order.eq_ignore_ascii_case("order")
        && order_by.eq_ignore_ascii_case("by")
        && order_count.eq_ignore_ascii_case("count(*)")
        && descending.eq_ignore_ascii_case("desc")
        && native_simple_unquoted_identifier(table)
        && native_simple_unquoted_identifier(key)
        && filtered.eq_ignore_ascii_case(key)
        && grouped.eq_ignore_ascii_case(key))
    .then_some((table, key))
}

/// Recognizes the one aggregate whose exact answer is certified by a native frequency synopsis.
/// Keep this check strict: every clause it does not understand belongs to the regular binder.
pub(crate) fn native_nonzero_shape(ast: &Ast) -> Option<(&str, &str, &str)> {
    use ast::{
        BinaryExpr, BinaryOp, ColumnExpr, Distinct, FunctionExpr, LiteralExpr, LiteralKind,
        QueryBody, Source, StarExpr, Statement,
    };
    use brew_parser::NONE;

    let [Statement::Query(query_ref)] = ast.statements.as_slice() else {
        return None;
    };
    let query = ast.query(*query_ref);
    if query.ctes.len != 0
        || query.order_by.len != 0
        || query.order_by_all
        || query.limit != NONE
        || query.offset != NONE
        || query.limit_percent
    {
        return None;
    }
    let QueryBody::Select(select_ref) = query.body else {
        return None;
    };
    let select = ast.select(select_ref);
    if select.distinct != Distinct::No
        || select.group_by.len != 0
        || select.group_by_all
        || select.having != NONE
        || select.qualify != NONE
    {
        return None;
    }
    let [target] = ast.target_list(select.targets) else {
        return None;
    };
    let Some(&FunctionExpr { name, args, distinct: false, filter: NONE }) =
        ast.expr_as::<FunctionExpr>(target.expr)
    else {
        return None;
    };
    if name.len != 1 {
        return None;
    }
    let function = ast.name(name).next()?;
    if !function.eq_ignore_ascii_case("count") {
        return None;
    }
    let [arg] = ast.expr_list(args) else {
        return None;
    };
    if !matches!(
        ast.expr_as::<StarExpr>(*arg),
        Some(&StarExpr { qualifier, replacements }) if qualifier.len == 0 && replacements.len == 0
    ) {
        return None;
    }
    let [source] = ast.source_list(select.from) else {
        return None;
    };
    let Source::Table { name, alias: NONE, columns } = ast.source(*source) else {
        return None;
    };
    if columns.len != 0 {
        return None;
    }
    if name.len != 1 {
        return None;
    }
    let table = ast.name(name).next()?;
    let Some(&BinaryExpr { op: BinaryOp::NotEq, left, right }) =
        ast.expr_as::<BinaryExpr>(select.filter)
    else {
        return None;
    };
    let (column, zero) = if let Some(&ColumnExpr { name }) = ast.expr_as::<ColumnExpr>(left)
        && let Some(&LiteralExpr { kind: LiteralKind::Number, text }) =
            ast.expr_as::<LiteralExpr>(right)
    {
        (name, text)
    } else if let Some(&LiteralExpr { kind: LiteralKind::Number, text }) =
        ast.expr_as::<LiteralExpr>(left)
        && let Some(&ColumnExpr { name }) = ast.expr_as::<ColumnExpr>(right)
    {
        (name, text)
    } else {
        return None;
    };
    if ast.string(zero) != "0" {
        return None;
    }
    if column.len != 1 {
        return None;
    }
    let column = ast.name(column).next()?;
    Some((
        table,
        column,
        if target.alias == NONE { "count_star()" } else { ast.string(target.alias) },
    ))
}

pub(crate) fn native_column_aggregate<'a>(
    ast: &'a Ast,
    expr: ast::ExprRef,
    function: &str,
) -> Option<&'a str> {
    use brew_parser::NONE;
    let Some(&ast::FunctionExpr { name, args, distinct: false, filter: NONE }) =
        ast.expr_as::<ast::FunctionExpr>(expr)
    else {
        return None;
    };
    if name.len != 1 || !ast.name(name).next()?.eq_ignore_ascii_case(function) {
        return None;
    }
    let [argument] = ast.expr_list(args) else { return None };
    let Some(&ast::ColumnExpr { name }) = ast.expr_as::<ast::ColumnExpr>(*argument) else {
        return None;
    };
    (name.len == 1).then(|| ast.name(name).next()).flatten()
}

pub(crate) fn native_three_aggregate_shape(ast: &Ast) -> Option<(&str, &str, &str, [String; 3])> {
    use ast::{Distinct, FunctionExpr, QueryBody, Source, StarExpr, Statement};
    use brew_parser::NONE;

    let [Statement::Query(query_ref)] = ast.statements.as_slice() else { return None };
    let query = ast.query(*query_ref);
    if query.ctes.len != 0
        || query.order_by.len != 0
        || query.order_by_all
        || query.limit != NONE
        || query.offset != NONE
        || query.limit_percent
    {
        return None;
    }
    let QueryBody::Select(select_ref) = query.body else { return None };
    let select = ast.select(select_ref);
    if select.distinct != Distinct::No
        || select.filter != NONE
        || select.group_by.len != 0
        || select.group_by_all
        || select.having != NONE
        || select.qualify != NONE
    {
        return None;
    }
    let [sum, count, average] = ast.target_list(select.targets) else { return None };
    let sum_column = native_column_aggregate(ast, sum.expr, "sum")?;
    let average_column = native_column_aggregate(ast, average.expr, "avg")?;
    let Some(&FunctionExpr { name, args, distinct: false, filter: NONE }) =
        ast.expr_as::<FunctionExpr>(count.expr)
    else {
        return None;
    };
    if name.len != 1 || !ast.name(name).next()?.eq_ignore_ascii_case("count") {
        return None;
    }
    let [argument] = ast.expr_list(args) else { return None };
    if !matches!(
        ast.expr_as::<StarExpr>(*argument),
        Some(&StarExpr { qualifier, replacements }) if qualifier.len == 0 && replacements.len == 0
    ) {
        return None;
    }
    let [source] = ast.source_list(select.from) else { return None };
    let Source::Table { name, alias: NONE, columns } = ast.source(*source) else { return None };
    if name.len != 1 || columns.len != 0 {
        return None;
    }
    let table = ast.name(name).next()?;
    let names = [
        if sum.alias == NONE { format!("sum({sum_column})") } else { ast.string(sum.alias).into() },
        if count.alias == NONE { "count_star()".into() } else { ast.string(count.alias).into() },
        if average.alias == NONE {
            format!("avg({average_column})")
        } else {
            ast.string(average.alias).into()
        },
    ];
    Some((table, sum_column, average_column, names))
}

pub(crate) fn native_single_average_shape(ast: &Ast) -> Option<(&str, &str, String)> {
    use ast::{Distinct, QueryBody, Source, Statement};
    use brew_parser::NONE;

    let [Statement::Query(query_ref)] = ast.statements.as_slice() else { return None };
    let query = ast.query(*query_ref);
    if query.ctes.len != 0
        || query.order_by.len != 0
        || query.order_by_all
        || query.limit != NONE
        || query.offset != NONE
        || query.limit_percent
    {
        return None;
    }
    let QueryBody::Select(select_ref) = query.body else { return None };
    let select = ast.select(select_ref);
    if select.distinct != Distinct::No
        || select.filter != NONE
        || select.group_by.len != 0
        || select.group_by_all
        || select.having != NONE
        || select.qualify != NONE
    {
        return None;
    }
    let [target] = ast.target_list(select.targets) else { return None };
    let column = native_column_aggregate(ast, target.expr, "avg")?;
    let [source] = ast.source_list(select.from) else { return None };
    let Source::Table { name, alias: NONE, columns } = ast.source(*source) else { return None };
    if name.len != 1 || columns.len != 0 {
        return None;
    }
    let table = ast.name(name).next()?;
    let name = if target.alias == NONE {
        format!("avg({column})")
    } else {
        ast.string(target.alias).into()
    };
    Some((table, column, name))
}

pub(crate) fn native_single_distinct_shape(ast: &Ast) -> Option<(&str, &str, String)> {
    use ast::{ColumnExpr, Distinct, FunctionExpr, QueryBody, Source, Statement};
    use brew_parser::NONE;

    let [Statement::Query(query_ref)] = ast.statements.as_slice() else { return None };
    let query = ast.query(*query_ref);
    if query.ctes.len != 0
        || query.order_by.len != 0
        || query.order_by_all
        || query.limit != NONE
        || query.offset != NONE
        || query.limit_percent
    {
        return None;
    }
    let QueryBody::Select(select_ref) = query.body else { return None };
    let select = ast.select(select_ref);
    if select.distinct != Distinct::No
        || select.filter != NONE
        || select.group_by.len != 0
        || select.group_by_all
        || select.having != NONE
        || select.qualify != NONE
    {
        return None;
    }
    let [target] = ast.target_list(select.targets) else { return None };
    let Some(&FunctionExpr { name, args, distinct: true, filter: NONE }) =
        ast.expr_as::<FunctionExpr>(target.expr)
    else {
        return None;
    };
    if name.len != 1 || !ast.name(name).next()?.eq_ignore_ascii_case("count") {
        return None;
    }
    let [argument] = ast.expr_list(args) else { return None };
    let Some(&ColumnExpr { name }) = ast.expr_as::<ColumnExpr>(*argument) else { return None };
    if name.len != 1 {
        return None;
    }
    let column = ast.name(name).next()?;
    let [source] = ast.source_list(select.from) else { return None };
    let Source::Table { name, alias: NONE, columns } = ast.source(*source) else { return None };
    if name.len != 1 || columns.len != 0 {
        return None;
    }
    let table = ast.name(name).next()?;
    let name = if target.alias == NONE {
        format!("count(DISTINCT {column})")
    } else {
        ast.string(target.alias).into()
    };
    Some((table, column, name))
}

pub(crate) fn native_extrema_shape(ast: &Ast) -> Option<(&str, &str, [String; 2])> {
    use ast::{Distinct, QueryBody, Source, Statement};
    use brew_parser::NONE;

    let [Statement::Query(query_ref)] = ast.statements.as_slice() else { return None };
    let query = ast.query(*query_ref);
    if query.ctes.len != 0
        || query.order_by.len != 0
        || query.order_by_all
        || query.limit != NONE
        || query.offset != NONE
        || query.limit_percent
    {
        return None;
    }
    let QueryBody::Select(select_ref) = query.body else { return None };
    let select = ast.select(select_ref);
    if select.distinct != Distinct::No
        || select.filter != NONE
        || select.group_by.len != 0
        || select.group_by_all
        || select.having != NONE
        || select.qualify != NONE
    {
        return None;
    }
    let [minimum, maximum] = ast.target_list(select.targets) else { return None };
    let column = native_column_aggregate(ast, minimum.expr, "min")?;
    let other = native_column_aggregate(ast, maximum.expr, "max")?;
    if !column.eq_ignore_ascii_case(other) {
        return None;
    }
    let [source] = ast.source_list(select.from) else { return None };
    let Source::Table { name, alias: NONE, columns } = ast.source(*source) else { return None };
    if name.len != 1 || columns.len != 0 {
        return None;
    }
    let table = ast.name(name).next()?;
    let names = [
        if minimum.alias == NONE {
            format!("min({column})")
        } else {
            ast.string(minimum.alias).into()
        },
        if maximum.alias == NONE {
            format!("max({column})")
        } else {
            ast.string(maximum.alias).into()
        },
    ];
    Some((table, column, names))
}

pub(crate) fn native_integer_value(ty: &LogicalType, value: i128) -> Option<Value> {
    Some(match ty {
        LogicalType::TinyInt => Value::TinyInt(i8::try_from(value).ok()?),
        LogicalType::SmallInt => Value::SmallInt(i16::try_from(value).ok()?),
        LogicalType::Integer => Value::Integer(i32::try_from(value).ok()?),
        LogicalType::BigInt => Value::BigInt(i64::try_from(value).ok()?),
        LogicalType::UTinyInt => Value::UTinyInt(u8::try_from(value).ok()?),
        LogicalType::USmallInt => Value::USmallInt(u16::try_from(value).ok()?),
        LogicalType::UInteger => Value::UInteger(u32::try_from(value).ok()?),
        LogicalType::UBigInt => Value::UBigInt(u64::try_from(value).ok()?),
        LogicalType::Date => Value::Date(i32::try_from(value).ok()?),
        _ => return None,
    })
}

impl Database {
    /// Returns a filtered count for the narrow read-only CSV path without building a query
    /// result. The count is derived from a leading zero frequency, the row count, and
    /// null statistics when the statement runs.
    pub fn query_native_nonzero_value_once(path: &str, sql: &str) -> Result<Option<i64>> {
        let Some((table, column)) = native_simple_nonzero_statement(sql) else { return Ok(None) };
        let native = brew_storage_native::Catalog::open(path)?;
        let Some(table) = native.names().find(|name| name.eq_ignore_ascii_case(table)) else {
            return Ok(None);
        };
        let Some(fields) = native.table_fields(table) else { return Ok(None) };
        let Some(index) = fields.iter().position(|field| field.name.eq_ignore_ascii_case(column))
        else {
            return Ok(None);
        };
        if !matches!(
            fields[index].ty,
            LogicalType::TinyInt
                | LogicalType::SmallInt
                | LogicalType::Integer
                | LogicalType::BigInt
                | LogicalType::UTinyInt
                | LogicalType::USmallInt
                | LogicalType::UInteger
                | LogicalType::UBigInt
        ) {
            return Ok(None);
        }
        Ok(native.nonzero_count(table, index)?.and_then(|count| i64::try_from(count).ok()))
    }
}

impl Database {
    /// Scans one native integer column and counts its nonzero values while this SQL runs.
    /// The file's range statistic selects a small dense counter when possible; no frequency
    /// statistic supplies a group or a count.
    pub fn query_native_group_count_once(
        path: &str,
        sql: &str,
    ) -> Result<Option<Vec<(i128, i64)>>> {
        let Some((table, column)) = native_simple_group_count_statement(sql) else {
            return Ok(None);
        };
        let catalog = brew_storage_native::Catalog::open(path)?;
        let Some(name) = catalog.names().find(|name| name.eq_ignore_ascii_case(table)) else {
            return Ok(None);
        };
        let Some(fields) = catalog.table_fields(name) else { return Ok(None) };
        let Some(index) = fields.iter().position(|field| field.name.eq_ignore_ascii_case(column))
        else {
            return Ok(None);
        };
        if !matches!(
            fields[index].ty,
            LogicalType::TinyInt
                | LogicalType::SmallInt
                | LogicalType::Integer
                | LogicalType::BigInt
                | LogicalType::UTinyInt
                | LogicalType::USmallInt
                | LogicalType::UInteger
                | LogicalType::UBigInt
        ) {
            return Ok(None);
        }
        // A one-column counter is useful for a small domain. Leave high-cardinality grouping to
        // the general executor instead of growing a tree for millions of distinct keys here.
        let distinct = catalog.distinct_count(name, index)?;
        if distinct.is_some_and(|count| count > 4096) {
            return Ok(None);
        }
        let mut dense = match catalog.integer_extremes(name, index)? {
            Some(brew_storage_native::IntegerExtremes::Values { low, high })
                if (0..=4096).contains(&(high - low)) =>
            {
                Some((low, vec![0_u64; usize::try_from(high - low + 1).unwrap_or(0)]))
            }
            _ => None,
        };
        if distinct.is_none() && dense.is_none() {
            return Ok(None);
        }
        let mut sparse = BTreeMap::<i128, u64>::new();
        let folded = catalog.integer_fold(name, index, |value, count| {
            if value == 0 {
                return Ok(());
            }
            let value = i128::from(value);
            if let Some((low, dense_counts)) = &mut dense {
                let at = usize::try_from(value - *low).unwrap_or(usize::MAX);
                if let Some(held) = dense_counts.get_mut(at) {
                    *held += count;
                    return Ok(());
                }
            }
            *sparse.entry(value).or_default() += count;
            Ok(())
        })?;
        if folded.is_none() {
            let reader = catalog.table(name)?;
            for part in 0..reader.parts() {
                if let Some(counts) = reader.integer_tally(part, index)? {
                    for (value, count) in counts {
                        if value == 0 {
                            continue;
                        }
                        let value = i128::from(value);
                        if let Some((low, dense_counts)) = &mut dense {
                            let at = usize::try_from(value - *low).unwrap_or(usize::MAX);
                            if let Some(held) = dense_counts.get_mut(at) {
                                *held += count;
                                continue;
                            }
                        }
                        *sparse.entry(value).or_default() += count;
                    }
                    continue;
                }
                let chunk = reader.read(part, &[index])?;
                let column = chunk
                    .into_columns()
                    .into_iter()
                    .next()
                    .ok_or_else(|| Error::internal("native column scan returned no column"))?
                    .into_flat()?;
                let validity = column.validity();
                macro_rules! count_values {
                    ($values:expr) => {
                        if let Some((low, counts)) = &mut dense {
                            if column.none_null() {
                                for &value in $values.as_slice() {
                                    let value = i128::from(value);
                                    if value != 0 {
                                        let at =
                                            usize::try_from(value - *low).unwrap_or(usize::MAX);
                                        if let Some(held) = counts.get_mut(at) {
                                            *held += 1;
                                        } else {
                                            *sparse.entry(value).or_default() += 1;
                                        }
                                    }
                                }
                            } else {
                                for (row, &value) in $values.as_slice().iter().enumerate() {
                                    let value = i128::from(value);
                                    if value != 0 && validity.is_valid(row) {
                                        let at =
                                            usize::try_from(value - *low).unwrap_or(usize::MAX);
                                        if let Some(held) = counts.get_mut(at) {
                                            *held += 1;
                                        } else {
                                            *sparse.entry(value).or_default() += 1;
                                        }
                                    }
                                }
                            }
                        } else {
                            for (row, &value) in $values.as_slice().iter().enumerate() {
                                let value = i128::from(value);
                                if value != 0 && validity.is_valid(row) {
                                    *sparse.entry(value).or_default() += 1;
                                }
                            }
                        }
                    };
                }
                match column.data() {
                    Some(Data::Int8(values)) => count_values!(values),
                    Some(Data::Int16(values)) => count_values!(values),
                    Some(Data::Int32(values)) => count_values!(values),
                    Some(Data::Int64(values)) => count_values!(values),
                    Some(Data::UInt8(values)) => count_values!(values),
                    Some(Data::UInt16(values)) => count_values!(values),
                    Some(Data::UInt32(values)) => count_values!(values),
                    Some(Data::UInt64(values)) => count_values!(values),
                    _ => return Ok(None),
                }
            }
        }
        if let Some((low, counts)) = dense {
            for (at, count) in counts.into_iter().enumerate() {
                if count != 0 {
                    sparse.insert(low + at as i128, count);
                }
            }
        }
        let mut groups = sparse
            .into_iter()
            .map(|(value, count)| i64::try_from(count).map(|count| (value, count)))
            .collect::<std::result::Result<Vec<_>, _>>()
            .map_err(|_| Error::internal("grouped count exceeds BIGINT"))?;
        groups.sort_unstable_by(|(left_value, left_count), (right_value, right_count)| {
            right_count.cmp(left_count).then_with(|| left_value.cmp(right_value))
        });
        Ok(Some(groups))
    }
}

impl Database {
    /// Returns a sum, row count and average from certified native column sums.
    /// The shell can format these on its single-statement, read-only path.
    pub fn query_native_three_values_once(
        path: &str,
        sql: &str,
    ) -> Result<Option<(i128, i64, f64)>> {
        let Some((table_name, sum_column, avg_column)) = native_simple_three_statement(sql) else {
            return Ok(None);
        };
        let catalog = brew_storage_native::Catalog::open(path)?;
        let Some(name) = catalog.names().find(|name| name.eq_ignore_ascii_case(table_name)) else {
            return Ok(None);
        };
        let Some(fields) = catalog.table_fields(name) else { return Ok(None) };
        let Some(sum_column) =
            fields.iter().position(|field| field.name.eq_ignore_ascii_case(sum_column))
        else {
            return Ok(None);
        };
        let Some(avg_column) =
            fields.iter().position(|field| field.name.eq_ignore_ascii_case(avg_column))
        else {
            return Ok(None);
        };
        let Some(sums) = catalog.aggregate_sums(name, &[sum_column, avg_column])? else {
            return Ok(None);
        };
        let Ok(rows) = i64::try_from(sums.rows) else { return Ok(None) };
        let (sum, sum_count) = sums.columns[0];
        let (avg_sum, avg_count) = sums.columns[1];
        if sum_count == 0 || avg_count == 0 {
            return Ok(None);
        }
        let average = avg_sum as f64 / avg_count as f64;
        Ok(Some((sum, rows, average)))
    }
}

impl Database {
    /// Reads a certified integer average for a simple one-statement CSV invocation without
    /// allocating a parsed query or result vectors. Null and unsupported cases use the normal path.
    pub fn query_native_average_value_once(path: &str, sql: &str) -> Result<Option<f64>> {
        let Some((table, column)) = native_simple_average_statement(sql) else {
            return Ok(None);
        };
        let catalog = brew_storage_native::Catalog::open(path)?;
        let Some(name) = catalog.names().find(|name| name.eq_ignore_ascii_case(table)) else {
            return Ok(None);
        };
        let Some(fields) = catalog.table_fields(name) else { return Ok(None) };
        let Some(index) = fields.iter().position(|field| field.name.eq_ignore_ascii_case(column))
        else {
            return Ok(None);
        };
        let Some(sums) = catalog.aggregate_sums(name, &[index])? else {
            return Ok(None);
        };
        let (sum, count) = sums.columns[0];
        if count == 0 {
            return Ok(None);
        }
        Ok(Some(sum as f64 / count as f64))
    }
}

impl Database {
    /// Reads a certified distinct count for a simple read-only CSV invocation without building
    /// a parsed query or result vectors. Missing certificates use regular execution.
    pub fn query_native_distinct_value_once(path: &str, sql: &str) -> Result<Option<i64>> {
        let Some((table, column)) = native_simple_distinct_statement(sql) else {
            return Ok(None);
        };
        let catalog = brew_storage_native::Catalog::open(path)?;
        let Some(name) = catalog.names().find(|name| name.eq_ignore_ascii_case(table)) else {
            return Ok(None);
        };
        let Some(fields) = catalog.table_fields(name) else { return Ok(None) };
        let Some(index) = fields.iter().position(|field| field.name.eq_ignore_ascii_case(column))
        else {
            return Ok(None);
        };
        let Some(count) = catalog.distinct_count(name, index)? else {
            return Ok(None);
        };
        Ok(i64::try_from(count).ok())
    }
}

impl Database {
    /// Reads certified bounds for a simple one-statement CSV invocation without constructing a
    /// parsed query or result vectors. Null and unsupported bounds use regular execution.
    pub fn query_native_extrema_values_once(
        path: &str,
        sql: &str,
    ) -> Result<Option<NativeExtremaValues>> {
        let Some((table, column)) = native_simple_extrema_statement(sql) else {
            return Ok(None);
        };
        let catalog = brew_storage_native::Catalog::open(path)?;
        let Some(name) = catalog.names().find(|name| name.eq_ignore_ascii_case(table)) else {
            return Ok(None);
        };
        let Some(fields) = catalog.table_fields(name) else { return Ok(None) };
        let Some(index) = fields.iter().position(|field| field.name.eq_ignore_ascii_case(column))
        else {
            return Ok(None);
        };
        let Some(brew_storage_native::IntegerExtremes::Values { low, high }) =
            catalog.integer_extremes(name, index)?
        else {
            return Ok(None);
        };
        let ty = &fields[index].ty;
        if native_integer_value(ty, low).is_none() || native_integer_value(ty, high).is_none() {
            return Ok(None);
        }
        Ok(Some(match ty {
            LogicalType::Date => {
                let (Ok(low), Ok(high)) = (i32::try_from(low), i32::try_from(high)) else {
                    return Ok(None);
                };
                NativeExtremaValues::Date { low, high }
            }
            _ => NativeExtremaValues::Integer { low, high },
        }))
    }
}

impl Database {
    /// Answers supported read-only aggregates directly from certified native synopses.
    /// Other statements return `None` so the caller can use a regular database connection.
    pub fn query_native_once(path: &str, sql: &str) -> Result<Option<QueryResult>> {
        let ast = brew_parser_duckdb::parse_ast(sql)?;
        let nonzero = native_nonzero_shape(&ast);
        let three = native_three_aggregate_shape(&ast);
        let average = native_single_average_shape(&ast);
        let distinct = native_single_distinct_shape(&ast);
        let extrema = native_extrema_shape(&ast);
        let Some(table) = nonzero
            .map(|(table, _, _)| table)
            .or_else(|| three.as_ref().map(|(table, _, _, _)| *table))
            .or_else(|| average.as_ref().map(|(table, _, _)| *table))
            .or_else(|| distinct.as_ref().map(|(table, _, _)| *table))
            .or_else(|| extrema.as_ref().map(|(table, _, _)| *table))
        else {
            return Ok(None);
        };
        let native = brew_storage_native::Catalog::open(path)?;
        let Some((stored_name, fields)) = native
            .names()
            .find(|stored| stored.eq_ignore_ascii_case(table))
            .and_then(|stored| native.table_fields(stored).map(|fields| (stored, fields)))
        else {
            return Ok(None);
        };
        if let Some((_, column, name)) = nonzero {
            let Some(index) =
                fields.iter().position(|field| field.name.eq_ignore_ascii_case(column))
            else {
                return Ok(None);
            };
            let Some(count) = native.nonzero_count(stored_name, index)? else {
                return Ok(None);
            };
            let Ok(count) = i64::try_from(count) else {
                return Ok(None);
            };
            let vector = Vector::from_values(LogicalType::BigInt, &[Value::BigInt(count)])?;
            let chunk = Chunk::new(vec![vector])?;
            return Ok(Some(QueryResult::new(
                vec![name.to_string()],
                vec![LogicalType::BigInt],
                vec![chunk],
                Memory::unlimited().reservation(),
            )));
        }
        if let Some((_, column, name)) = average {
            let Some(index) =
                fields.iter().position(|field| field.name.eq_ignore_ascii_case(column))
            else {
                return Ok(None);
            };
            let Some(sums) = native.aggregate_sums(stored_name, &[index])? else {
                return Ok(None);
            };
            let (sum, count) = sums.columns[0];
            let value =
                if count == 0 { Value::Null } else { Value::Double(sum as f64 / count as f64) };
            let vector = Vector::from_values(LogicalType::Double, &[value])?;
            let chunk = Chunk::new(vec![vector])?;
            return Ok(Some(QueryResult::new(
                vec![name],
                vec![LogicalType::Double],
                vec![chunk],
                Memory::unlimited().reservation(),
            )));
        }
        if let Some((_, column, name)) = distinct {
            let Some(index) =
                fields.iter().position(|field| field.name.eq_ignore_ascii_case(column))
            else {
                return Ok(None);
            };
            let Some(count) = native.distinct_count(stored_name, index)? else {
                return Ok(None);
            };
            let Ok(count) = i64::try_from(count) else {
                return Ok(None);
            };
            let vector = Vector::from_values(LogicalType::BigInt, &[Value::BigInt(count)])?;
            let chunk = Chunk::new(vec![vector])?;
            return Ok(Some(QueryResult::new(
                vec![name],
                vec![LogicalType::BigInt],
                vec![chunk],
                Memory::unlimited().reservation(),
            )));
        }
        if let Some((_, column, names)) = extrema {
            let Some(index) =
                fields.iter().position(|field| field.name.eq_ignore_ascii_case(column))
            else {
                return Ok(None);
            };
            let Some(ends) = native.integer_extremes(stored_name, index)? else {
                return Ok(None);
            };
            let ty = fields[index].ty.clone();
            let (low, high) = match ends {
                brew_storage_native::IntegerExtremes::Null => (Value::Null, Value::Null),
                brew_storage_native::IntegerExtremes::Values { low, high } => {
                    let Some(low) = native_integer_value(&ty, low) else { return Ok(None) };
                    let Some(high) = native_integer_value(&ty, high) else { return Ok(None) };
                    (low, high)
                }
            };
            let chunk = Chunk::new(vec![
                Vector::from_values(ty.clone(), &[low])?,
                Vector::from_values(ty.clone(), &[high])?,
            ])?;
            return Ok(Some(QueryResult::new(
                Vec::from(names),
                vec![ty.clone(), ty],
                vec![chunk],
                Memory::unlimited().reservation(),
            )));
        }
        let Some((_, sum_column, avg_column, names)) = three else {
            return Ok(None);
        };
        let Some(sum_index) =
            fields.iter().position(|field| field.name.eq_ignore_ascii_case(sum_column))
        else {
            return Ok(None);
        };
        let Some(avg_index) =
            fields.iter().position(|field| field.name.eq_ignore_ascii_case(avg_column))
        else {
            return Ok(None);
        };
        let Some(sums) = native.aggregate_sums(stored_name, &[sum_index, avg_index])? else {
            return Ok(None);
        };
        let Ok(rows) = i64::try_from(sums.rows) else {
            return Ok(None);
        };
        let (sum, sum_count) = sums.columns[0];
        let (avg_sum, avg_count) = sums.columns[1];
        let types = vec![LogicalType::HugeInt, LogicalType::BigInt, LogicalType::Double];
        let values = [
            if sum_count == 0 { Value::Null } else { Value::HugeInt(sum) },
            Value::BigInt(rows),
            if avg_count == 0 {
                Value::Null
            } else {
                Value::Double(avg_sum as f64 / avg_count as f64)
            },
        ];
        let vectors = types
            .iter()
            .cloned()
            .zip(values)
            .map(|(ty, value)| Vector::from_values(ty, &[value]))
            .collect::<Result<Vec<_>>>()?;
        let chunk = Chunk::new(vectors)?;
        Ok(Some(QueryResult::new(
            Vec::from(names),
            types,
            vec![chunk],
            Memory::unlimited().reservation(),
        )))
    }
}
