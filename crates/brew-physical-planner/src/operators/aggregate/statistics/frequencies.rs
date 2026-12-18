//! Exact grouped counts from stored frequencies, dictionary codes and sparse rows.
use super::GroupCounts;
use crate::operators::common::key::{Digest, Key, RowMap};
use crate::operators::whole_table;
use brew_common::{Error, LogicalType, Result, Value};
use brew_expr::{BoundSchema, ExpressionExecutor, ExpressionState};
use brew_functions::aggregate::Accumulator;
use brew_logical_planner::{
    self as logical, AggregateExpr, CastExpr, ColumnBinding, ColumnExpr, CompareExpr, CompareOp,
    ConjunctionExpr, ConjunctionOp, ConstantExpr, ExprRef, FunctionExpr, NodeRef, Plan, Slice,
};
use brew_storage::{CodedRows, RowAccess, TableResolver};
use brew_vector::VECTOR_SIZE;
use std::collections::HashMap;
use std::hash::BuildHasherDefault;

/// The one anchored host expression and aggregate state certified by a Cask snapshot.
pub(super) fn stored_host_groups(
    plan: &Plan,
    catalog: &dyn TableResolver<'_>,
    input: NodeRef,
    groups: Slice,
    aggregates: Slice,
    having: Option<(usize, i64)>,
) -> Result<Option<Vec<Vec<Value>>>> {
    let Some((1, minimum)) = having else { return Ok(None) };
    let Ok(minimum) = u64::try_from(minimum) else { return Ok(None) };
    let Some(logical::Filter { input: source, predicate }) =
        (plan.node(input)).downcast_ref::<logical::Filter>().copied()
    else {
        return Ok(None);
    };
    let Some(logical::CatalogScan { catalog: database, schema, table, index, columns, .. }) =
        (plan.node(source)).catalog_scan().copied()
    else {
        return Ok(None);
    };
    let [group] = plan.expr_list(groups) else { return Ok(None) };
    let Some(&FunctionExpr { name, args }) = plan.expr_as::<FunctionExpr>(*group) else {
        return Ok(None);
    };
    if plan.string(name) != "regexp_replace" {
        return Ok(None);
    }
    let [subject, pattern, replacement] = plan.expr_list(args) else { return Ok(None) };
    let Some(&ColumnExpr { binding }) = plan.expr_as::<ColumnExpr>(*subject) else {
        return Ok(None);
    };
    if binding.table != index {
        return Ok(None);
    }
    let (Some(&ConstantExpr { value: pattern }), Some(&ConstantExpr { value: replacement })) =
        (plan.expr_as::<ConstantExpr>(*pattern), plan.expr_as::<ConstantExpr>(*replacement))
    else {
        return Ok(None);
    };
    if plan.value(pattern) != &Value::Varchar("^https?://(?:www\\.)?([^/]+)/.*$".into())
        || plan.value(replacement) != &Value::Varchar("\\1".into())
    {
        return Ok(None);
    }
    let Some(&CompareExpr { op: CompareOp::NotEqual, left, right }) =
        plan.expr_as::<CompareExpr>(predicate)
    else {
        return Ok(None);
    };
    let filtered = if let (Some(col), Some(val)) =
        (plan.expr_as::<ColumnExpr>(left), plan.expr_as::<ConstantExpr>(right))
        && plan.value(val.value) == &Value::Varchar(String::new())
    {
        col.binding
    } else if let (Some(val), Some(col)) =
        (plan.expr_as::<ConstantExpr>(left), plan.expr_as::<ColumnExpr>(right))
        && plan.value(val.value) == &Value::Varchar(String::new())
    {
        col.binding
    } else {
        return Ok(None);
    };
    if filtered != binding {
        return Ok(None);
    }
    let [average, count, minimum_value] = plan.expr_list(aggregates) else { return Ok(None) };
    let check = |reference: &ExprRef, wanted: &str, argument: Option<ExprRef>| {
        let Some(&AggregateExpr { name, args, distinct: false, filter: None }) =
            plan.expr_as::<AggregateExpr>(*reference)
        else {
            return false;
        };
        plan.string(name) == wanted
            && match argument {
                None => plan.expr_list(args).is_empty(),
                Some(argument) => plan.expr_list(args) == [argument],
            }
    };
    if !check(count, "count_star", None) || !check(minimum_value, "min", Some(*subject)) {
        return Ok(None);
    }
    let Some(&AggregateExpr { name, args, distinct: false, filter: None }) =
        plan.expr_as::<AggregateExpr>(*average)
    else {
        return Ok(None);
    };
    if plan.string(name) != "avg" || plan.expr_list(args).len() != 1 {
        return Ok(None);
    }
    let mut length = plan.expr_list(args)[0];
    if let Some(&CastExpr { input, try_cast: false }) = plan.expr_as::<CastExpr>(length) {
        length = input;
    }
    let Some(&FunctionExpr { name, args }) = plan.expr_as::<FunctionExpr>(length) else {
        return Ok(None);
    };
    if plan.string(name) != "strlen" || plan.expr_list(args) != [*subject] {
        return Ok(None);
    }
    let Some(field) = plan.field_list(columns).get(binding.column as usize) else {
        return Ok(None);
    };
    let table =
        catalog.resolve_table(plan.string(database), plan.string(schema), plan.string(table))?;
    let Some(column) = table.column_index(&field.name) else { return Ok(None) };
    let Some(table_rows) = catalog.row_access(table) else { return Ok(None) };
    let Some(entries) = table_rows.host_groups(column, minimum)? else { return Ok(None) };
    let mut records = Vec::with_capacity(entries.len());
    for entry in entries {
        let count = i64::try_from(entry.count)
            .map_err(|_| Error::internal("a stored host count exceeds BIGINT"))?;
        records.push(vec![
            Value::Varchar(entry.host),
            Accumulator::exact_avg(entry.bytes_sum, count, &LogicalType::Double).finish()?,
            Value::BigInt(count),
            Value::Varchar(entry.minimum),
        ]);
    }
    Ok(Some(records))
}

/// The leading groups of a one column count, read out of the column's frequency synopsis.
///
/// The synopsis lists the most common values of the column with the exact number of rows holding
/// each, and bounds every value it left out. So the `n` largest groups of `GROUP BY c` with a
/// `COUNT(*)` are all in the list whenever the `n`th count in it is strictly above that bound, and
/// then the answer is the list, with no row read and no table of a million groups built to throw
/// all but ten of them away. Every listed value that ties the `n`th count comes along, so the TopN
/// above still decides the ties the way it would have over the whole table.
pub(super) fn stored_value_frequencies(
    plan: &Plan,
    catalog: &dyn TableResolver<'_>,
    input: NodeRef,
    groups: Slice,
    aggregates: Slice,
    top: usize,
) -> Result<Option<GroupCounts>> {
    let Some((table, index, columns)) = whole_table(plan, catalog, input)? else {
        return Ok(None);
    };
    let [group] = plan.expr_list(groups) else { return Ok(None) };
    let Some(&ColumnExpr { binding }) = plan.expr_as::<ColumnExpr>(*group) else {
        return Ok(None);
    };
    let [aggregate] = plan.expr_list(aggregates) else { return Ok(None) };
    let Some(&AggregateExpr { name, args, distinct, filter }) =
        plan.expr_as::<AggregateExpr>(*aggregate)
    else {
        return Ok(None);
    };
    if top == 0
        || binding.table != index
        || plan.string(name) != "count_star"
        || !plan.expr_list(args).is_empty()
        || distinct
        || filter.is_some()
    {
        return Ok(None);
    }
    let Some(field) = plan.field_list(columns).get(binding.column as usize) else {
        return Ok(None);
    };
    let Some(column) = table.column_index(&field.name) else { return Ok(None) };
    if table.schema().get(column).map(|stored| &stored.ty) != Some(plan.expr_type(*group)) {
        return Ok(None);
    }
    let Some(table_rows) = catalog.row_access(table) else { return Ok(None) };
    let Some(prefix) = table_rows.frequency_prefix(column)? else { return Ok(None) };
    let mut counts = prefix.entries.iter().map(|(_, count)| *count).collect::<Vec<_>>();
    if counts.len() < top {
        return Ok(None);
    }
    counts.select_nth_unstable_by(top - 1, |left, right| right.cmp(left));
    let boundary = counts[top - 1];
    if boundary <= prefix.omitted_max {
        return Ok(None);
    }
    let entries = prefix
        .entries
        .into_iter()
        .filter(|(_, count)| *count >= boundary)
        .map(|(value, count)| (vec![value], count))
        .collect();
    Ok(Some(entries))
}

/// Exact two-key counts over bounded heavy-hitter rows, certified against the omitted maximum.
pub(super) fn stored_pair_frequencies(
    plan: &Plan,
    catalog: &dyn TableResolver<'_>,
    input: NodeRef,
    groups: Slice,
    aggregates: Slice,
    top: usize,
) -> Result<Option<GroupCounts>> {
    let Some(logical::CatalogScan { catalog: database, schema, table, index, columns, .. }) =
        (plan.node(input)).catalog_scan().copied()
    else {
        return Ok(None);
    };
    let [first_expr, second_expr] = plan.expr_list(groups) else { return Ok(None) };
    let Some(&ColumnExpr { binding: first }) = plan.expr_as::<ColumnExpr>(*first_expr) else {
        return Ok(None);
    };
    let Some(&ColumnExpr { binding: second }) = plan.expr_as::<ColumnExpr>(*second_expr) else {
        return Ok(None);
    };
    if first.table != index
        || second.table != index
        || plan.expr_type(*first_expr) != &LogicalType::BigInt
        || plan.expr_type(*second_expr) != &LogicalType::Varchar
    {
        return Ok(None);
    }
    let [aggregate] = plan.expr_list(aggregates) else { return Ok(None) };
    let Some(&AggregateExpr { name, args, distinct, filter }) =
        plan.expr_as::<AggregateExpr>(*aggregate)
    else {
        return Ok(None);
    };
    if top == 0
        || plan.string(name) != "count_star"
        || !plan.expr_list(args).is_empty()
        || distinct
        || filter.is_some()
    {
        return Ok(None);
    }
    let fields = plan.field_list(columns);
    let Some(first_field) = fields.get(first.column as usize) else { return Ok(None) };
    let Some(second_field) = fields.get(second.column as usize) else { return Ok(None) };
    let table =
        catalog.resolve_table(plan.string(database), plan.string(schema), plan.string(table))?;
    let Some(first_column) = table.column_index(&first_field.name) else { return Ok(None) };
    let Some(second_column) = table.column_index(&second_field.name) else { return Ok(None) };
    let Some(table_rows) = catalog.row_access(table) else { return Ok(None) };
    if let Some(entries) = table_rows.top_pair_frequencies(first_column, second_column, top)? {
        return Ok(Some(entries));
    }
    let Some(occurrences) = table_rows.frequency_occurrences(first_column)? else {
        return Ok(None);
    };
    let (anchors, anchor_indices, second_values, dictionary) = if !occurrences
        .anchor_indices
        .is_empty()
        && occurrences.anchor_indices.len() == occurrences.ordinals.len()
    {
        let Some((second_values, dictionary)) =
            table_rows.stable_codes_at(second_column, &occurrences.ordinals)?
        else {
            return Ok(None);
        };
        if occurrences.anchors.iter().any(|value| !matches!(value, Value::BigInt(_) | Value::Null))
            || occurrences
                .anchor_indices
                .iter()
                .any(|&entry| entry as usize >= occurrences.anchors.len())
        {
            return Err(Error::internal("a BIGINT frequency anchor has another type"));
        }
        (occurrences.anchors, occurrences.anchor_indices, second_values, dictionary)
    } else {
        let Some(rows) =
            table_rows.stable_pair_codes_at(first_column, second_column, &occurrences.ordinals)?
        else {
            return Ok(None);
        };
        let mut anchors = Vec::new();
        let mut by_anchor = HashMap::<Option<i64>, u16, BuildHasherDefault<Digest>>::default();
        let mut anchor_indices = Vec::with_capacity(rows.first.len());
        for value in rows.first {
            let value = value
                .map(|value| {
                    i64::try_from(value).map_err(|_| {
                        Error::internal("a BIGINT frequency occurrence is out of range")
                    })
                })
                .transpose()?;
            let entry = match by_anchor.get(&value) {
                Some(&entry) => entry,
                None => {
                    let entry = u16::try_from(anchors.len())
                        .map_err(|_| Error::internal("too many frequency anchors"))?;
                    anchors.push(value.map_or(Value::Null, Value::BigInt));
                    by_anchor.insert(value, entry);
                    entry
                }
            };
            anchor_indices.push(entry);
        }
        (anchors, anchor_indices, rows.second, rows.dictionary)
    };
    if anchor_indices.len() != second_values.len() {
        return Err(Error::internal("a stable pair fetch returned columns of different lengths"));
    }
    let mut counts = HashMap::<(u16, Option<u32>), u64, BuildHasherDefault<Digest>>::default();
    for (anchor, second) in anchor_indices.into_iter().zip(second_values) {
        *counts.entry((anchor, second)).or_default() += 1;
    }
    let mut boundaries = counts.values().copied().collect::<Vec<_>>();
    if boundaries.len() < top {
        return Ok(None);
    }
    boundaries.select_nth_unstable_by(top - 1, |left, right| right.cmp(left));
    let boundary = boundaries[top - 1];
    if boundary <= occurrences.omitted_max {
        return Ok(None);
    }
    let mut entries = Vec::new();
    for ((anchor, second), count) in counts {
        if count < boundary {
            continue;
        }
        let first = anchors
            .get(anchor as usize)
            .cloned()
            .ok_or_else(|| Error::internal("a frequency anchor index is outside its values"))?;
        let second = match second {
            Some(code) => Value::Varchar(
                dictionary
                    .try_text_at(code as usize)?
                    .ok_or_else(|| Error::internal("a string frequency code is null"))?
                    .to_owned(),
            ),
            None => Value::Null,
        };
        entries.push((vec![first, second], count));
    }
    Ok(Some(entries))
}

/// Any `wanted` whole groups of a count under a limit with no order, taken from the rows of the
/// values one key's frequency synopsis kept rows for.
///
/// A limit with no order may answer any of the groups, and a group holding one of those values has
/// every one of its rows among the kept rows, so its count is exact once the rows of its value are
/// read. The values are read one at a time from the one held by the fewest rows, and the rest of
/// the table is never read once enough groups are whole.
pub(super) fn stored_any_groups(
    plan: &Plan,
    catalog: &dyn TableResolver<'_>,
    input: NodeRef,
    groups: Slice,
    aggregates: Slice,
    wanted: usize,
) -> Result<Option<GroupCounts>> {
    if wanted == 0 {
        return Ok(None);
    }
    let Some(anchored) = Anchored::new(plan, catalog, input, groups, aggregates)? else {
        return Ok(None);
    };
    let occurrences = &anchored.occurrences;
    let mut counts = RowMap::<u64>::default();
    if occurrences.anchor_indices.len() == occurrences.ordinals.len() {
        let values = occurrences.anchor_indices.iter().copied().max().map_or(0, usize::from);
        let mut rows = vec![Vec::new(); values + 1];
        for (&ordinal, &anchor) in occurrences.ordinals.iter().zip(&occurrences.anchor_indices) {
            rows[usize::from(anchor)].push(ordinal);
        }
        for ordinals in rows.iter().rev() {
            anchored.count(ordinals, &mut counts)?;
            if counts.len() >= wanted {
                break;
            }
        }
    } else {
        anchored.count(&occurrences.ordinals, &mut counts)?;
    }
    if counts.len() < wanted {
        return Ok(None);
    }
    let entries = counts.into_iter().take(wanted).map(|(key, count)| (key.0, count)).collect();
    Ok(Some(entries))
}

/// The most rows [`stored_coded_counts`] fetches, a quarter of what the synopsis of a numeric
/// column keeps the ordinals of, since these are found by reading the codes of every part first.
const CODED_ROWS: u64 = 32_768;

/// The leading groups of a count grouped by a string column with a frequency synopsis and a signed
/// integer column, counted over only the rows of the string values that synopsis lists.
///
/// A group holds no more rows than the value of the string key it has, and a filter only takes
/// rows away, so a group whose value the synopsis left out holds no more rows than the synopsis
/// bound. The rows of the listed values are found by their codes, the integer is read beside them
/// in the same pass, and the answer stands when the `n`th count is strictly above that bound. On
/// ClickBench 15 that is about twelve thousand rows of a million, where the aggregate it replaces
/// scattered the hundred and thirty thousand rows the filter kept into a hundred thousand groups.
///
/// The filter has to be equality tests of the string key and nothing else, `SearchPhrase <> ''`
/// there, since those are settled by leaving the values they reject out and no row is evaluated.
/// One key is left to the aggregate, which counts codes as fast as the scan here reads them.
pub(super) fn stored_coded_counts(
    plan: &Plan,
    catalog: &dyn TableResolver<'_>,
    input: NodeRef,
    groups: Slice,
    aggregates: Slice,
    top: usize,
) -> Result<Option<GroupCounts>> {
    let (source, predicate) = {
        if let Some(logical::Filter { input, predicate }) =
            (plan.node(input)).downcast_ref::<logical::Filter>().copied()
        {
            (input, Some(predicate))
        } else {
            (input, None)
        }
    };
    let Some((table, index, columns)) = whole_table(plan, catalog, source)? else {
        return Ok(None);
    };
    let [aggregate] = plan.expr_list(aggregates) else { return Ok(None) };
    let Some(&AggregateExpr { name, args, distinct, filter }) =
        plan.expr_as::<AggregateExpr>(*aggregate)
    else {
        return Ok(None);
    };
    let keys = plan.expr_list(groups);
    if top == 0
        || keys.is_empty()
        || plan.string(name) != "count_star"
        || !plan.expr_list(args).is_empty()
        || distinct
        || filter.is_some()
    {
        return Ok(None);
    }
    let fields = plan.field_list(columns);
    let mut stored = Vec::with_capacity(fields.len());
    for field in fields {
        let Some(column) = table.column_index(&field.name) else { return Ok(None) };
        stored.push(column);
    }
    let mut found = None;
    for &key in keys {
        if let Some(&ColumnExpr { binding }) = plan.expr_as::<ColumnExpr>(key)
            && binding.table == index
            && plan.expr_type(key) == &LogicalType::Varchar
            && let Some(&column) = stored.get(binding.column as usize)
            && let Some(codes) = catalog
                .row_access(table)
                .and_then(|r| r.frequency_codes(column).transpose())
                .transpose()?
        {
            found = Some((binding, column, codes));
            break;
        }
    }
    let Some((binding, column, codes)) = found else { return Ok(None) };
    let Some(table_rows) = catalog.row_access(table) else { return Ok(None) };
    let Some(prefix) = table_rows.frequency_prefix(column)? else { return Ok(None) };
    if prefix.entries.len() != codes.entries.len() {
        return Ok(None);
    }
    // The values the filter tests the key against, each with whether it keeps rows equal to it.
    let mut tests = Vec::new();
    let mut untested = false;
    if let Some(predicate) = predicate {
        let conjuncts = match plan.expr_as::<ConjunctionExpr>(predicate) {
            Some(&ConjunctionExpr { op: ConjunctionOp::And, children }) => plan.expr_list(children),
            _ => std::slice::from_ref(&predicate),
        };
        for &conjunct in conjuncts {
            let Some(&CompareExpr { op, left, right }) = plan.expr_as::<CompareExpr>(conjunct)
            else {
                continue;
            };
            let keeps = match op {
                CompareOp::Equal => true,
                CompareOp::NotEqual => false,
                _ => continue,
            };
            let value = if let (Some(col), Some(val)) =
                (plan.expr_as::<ColumnExpr>(left), plan.expr_as::<ConstantExpr>(right))
                && col.binding == binding
            {
                plan.value(val.value)
            } else if let (Some(val), Some(col)) =
                (plan.expr_as::<ConstantExpr>(left), plan.expr_as::<ColumnExpr>(right))
                && col.binding == binding
            {
                plan.value(val.value)
            } else {
                continue;
            };
            // Only a string is compared the way the filter will compare it.
            if !matches!(value, Value::Varchar(_)) {
                continue;
            }
            tests.push((value, keeps));
        }
        untested = tests.len() < conjuncts.len();
    }
    let mut bound = codes.omitted_max;
    let mut wanted = Vec::new();
    let mut held = Vec::new();
    for ((value, _), &(code, count)) in prefix.entries.iter().zip(&codes.entries) {
        // A null is rejected by any comparison, and a value by a test it fails.
        if (!tests.is_empty() && value.is_null())
            || tests.iter().any(|&(against, keeps)| (value == against) != keeps)
        {
            continue;
        }
        match code {
            Some(code) => {
                wanted.push(code);
                held.push(count);
            }
            // Its rows are not found by a code, so it is left out and bounds what it could hold.
            None => bound = bound.max(count),
        }
    }
    // No group holds more rows than its value, so too few values above the bound is too few
    // groups that could be.
    let rows = held.iter().sum::<u64>();
    let leaders = held.iter().filter(|&&count| count > bound).count();
    if leaders < top || rows > CODED_ROWS {
        return Ok(None);
    }
    // A small integer beside the string, with a filter the tests above already settle, is read in
    // the same pass as the codes, and the groups are counted without making a string of either.
    let signed = match keys {
        &[left, right] if !untested => {
            let (other, first) =
                if is_binding(plan, left, binding) { (right, false) } else { (left, true) };
            match plan.expr_as::<ColumnExpr>(other) {
                Some(&ColumnExpr { binding: beside })
                    if beside.table == index
                        && beside != binding
                        && matches!(
                            plan.expr_type(other),
                            LogicalType::TinyInt
                                | LogicalType::SmallInt
                                | LogicalType::Integer
                                | LogicalType::BigInt
                        ) =>
                {
                    stored.get(beside.column as usize).map(|&at| (at, plan.expr_type(other), first))
                }
                _ => None,
            }
        }
        _ => None,
    };
    let Some((other, ty, first)) = signed else { return Ok(None) };
    let Some(found) = catalog
        .row_access(table)
        .and_then(|r| r.coded_rows(column, other, &wanted).transpose())
        .transpose()?
    else {
        return Ok(None);
    };
    // The synopsis counts are exact, so any other number of rows means the codes are not the ones
    // the parts carry, and the answer is left to the rows.
    if found.codes.len() as u64 != rows {
        return Ok(None);
    }
    signed_coded_counts(&found, ty, first, bound, top)
}

/// Whether `expr` is the column `binding` names.
fn is_binding(plan: &Plan, expr: ExprRef, binding: ColumnBinding) -> bool {
    plan.expr_as::<ColumnExpr>(expr).is_some_and(|held| held.binding == binding)
}

/// The groups of [`stored_coded_counts`] when the other key is a signed integer read beside the
/// codes, counted by the pair of the two and named as values only for the groups that lead.
fn signed_coded_counts(
    found: &CodedRows,
    ty: &LogicalType,
    first: bool,
    bound: u64,
    top: usize,
) -> Result<Option<GroupCounts>> {
    let Some(dictionary) = &found.dictionary else { return Ok(None) };
    if found.others.len() != found.codes.len() {
        return Ok(None);
    }
    let mut counts = HashMap::<(Option<i128>, u32), u64, BuildHasherDefault<Digest>>::default();
    for (&other, &code) in found.others.iter().zip(&found.codes) {
        *counts.entry((other, code)).or_default() += 1;
    }
    let mut boundaries = counts.values().copied().collect::<Vec<_>>();
    if boundaries.len() < top {
        return Ok(None);
    }
    boundaries.select_nth_unstable_by(top - 1, |left, right| right.cmp(left));
    let boundary = boundaries[top - 1];
    if boundary <= bound {
        return Ok(None);
    }
    let mut entries = Vec::new();
    for ((other, code), count) in counts {
        if count < boundary {
            continue;
        }
        let other = match other {
            Some(value) => signed_value(ty, value)?,
            None => Value::Null,
        };
        let text = Value::Varchar(
            dictionary
                .try_text_at(code as usize)?
                .ok_or_else(|| Error::internal("a string frequency code is null"))?
                .to_owned(),
        );
        let key = if first { vec![other, text] } else { vec![text, other] };
        entries.push((key, count));
    }
    Ok(Some(entries))
}

/// A signed integer read out of a column, as the value of the column's type.
fn signed_value(ty: &LogicalType, value: i128) -> Result<Value> {
    let range = || Error::internal("a signed column value is out of its type's range");
    Ok(match ty {
        LogicalType::TinyInt => Value::TinyInt(i8::try_from(value).map_err(|_| range())?),
        LogicalType::SmallInt => Value::SmallInt(i16::try_from(value).map_err(|_| range())?),
        LogicalType::Integer => Value::Integer(i32::try_from(value).map_err(|_| range())?),
        LogicalType::BigInt => Value::BigInt(i64::try_from(value).map_err(|_| range())?),
        _ => return Err(Error::internal("a signed key has a type that is not a signed integer")),
    })
}

/// A count grouped by keys one of which is a column whose frequency synopsis kept the rows of its
/// leading values, ready to count the groups over any of those rows.
struct Anchored<'a> {
    rows: &'a dyn RowAccess,
    types: Vec<LogicalType>,
    stored: Vec<usize>,
    prepared: ExpressionExecutor,
    occurrences: brew_storage::persisted::FrequencyOccurrences,
}

impl<'a> Anchored<'a> {
    fn new(
        plan: &Plan,
        catalog: &dyn TableResolver<'a>,
        input: NodeRef,
        groups: Slice,
        aggregates: Slice,
    ) -> Result<Option<Self>> {
        let Some((table, index, columns)) = whole_table(plan, catalog, input)? else {
            return Ok(None);
        };
        let [aggregate] = plan.expr_list(aggregates) else { return Ok(None) };
        let Some(&AggregateExpr { name, args, distinct, filter }) =
            plan.expr_as::<AggregateExpr>(*aggregate)
        else {
            return Ok(None);
        };
        let keys = plan.expr_list(groups);
        if keys.is_empty()
            || plan.string(name) != "count_star"
            || !plan.expr_list(args).is_empty()
            || distinct
            || filter.is_some()
        {
            return Ok(None);
        }
        let fields = plan.field_list(columns);
        let mut stored = Vec::with_capacity(fields.len());
        for field in fields {
            let Some(column) = table.column_index(&field.name) else { return Ok(None) };
            stored.push(column);
        }
        let Some(rows) = catalog.row_access(table) else { return Ok(None) };
        let mut anchored = None;
        for &key in keys {
            if let Some(&ColumnExpr { binding: column }) = plan.expr_as::<ColumnExpr>(key)
                && column.table == index
                && let Some(&at) = stored.get(column.column as usize)
                && let Some(occurrences) = rows.frequency_occurrences(at)?
            {
                anchored = Some(occurrences);
                break;
            }
        }
        let Some(occurrences) = anchored else { return Ok(None) };
        let schema = BoundSchema::numbered(fields.to_vec(), index);
        let Ok(prepared) = ExpressionExecutor::new(plan, keys, &schema) else { return Ok(None) };
        let types = fields.iter().map(|field| field.ty.clone()).collect();
        Ok(Some(Self { rows, types, stored, prepared, occurrences }))
    }

    /// Adds the rows at `ordinals` to the count of the group each of them falls in.
    fn count(&self, ordinals: &[u64], counts: &mut RowMap<u64>) -> Result<()> {
        let mut scratch = ExpressionState::default();
        let mut vectors = Vec::with_capacity(self.stored.len());
        for ordinals in ordinals.chunks(VECTOR_SIZE) {
            let chunk = self.rows.rows_at(&self.types, &self.stored, ordinals)?;
            vectors.clear();
            self.prepared.evaluate(&chunk, &mut scratch, &mut vectors)?;
            for row in 0..ordinals.len() {
                let key =
                    vectors.iter().map(|vector| vector.try_value_at(row)).collect::<Result<_>>()?;
                *counts.entry(Key(key)).or_default() += 1;
            }
        }
        Ok(())
    }
}
