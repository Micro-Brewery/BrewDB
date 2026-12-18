//! Scalar aggregates from exact statistics in the statement view.
use crate::operators::{stored_column, whole_table};
use brew_common::{Error, LogicalType, Result, Value};
use brew_functions::aggregate::Accumulator;
use brew_logical_planner::{
    self as logical, AggregateExpr, ColumnExpr, CompareExpr, CompareOp, ConstantExpr, NodeRef,
    Plan, Slice,
};
use brew_storage::engine::TableStorage;
use brew_storage::{RowAccess, TableResolver};

/// The values of the aggregate `node` of `plan`, when every one of them can be read from the
/// statistics of the table under it, or `None` when any call needs rows.
///
/// # Errors
///
/// When the table fails to say what it knows.
pub fn summarized(
    plan: &Plan,
    catalog: &dyn TableResolver<'_>,
    node: NodeRef,
) -> Result<Option<Vec<Value>>> {
    let Some(logical::Aggregate { input, groups, aggregates, .. }) =
        (plan.node(node)).downcast_ref::<logical::Aggregate>().copied()
    else {
        return Ok(None);
    };
    stored_summary(plan, catalog, input, groups, aggregates)
}

/// The stored column a grouping with no aggregates puts a whole table into groups by.
///
/// This is the shape `COUNT(DISTINCT column)` is planned as: one grouping that throws the rows away
/// and keeps the distinct values, with a count of those values over it. The one column it produces
/// is the group, so a binding into it names position zero and nothing else.
fn grouped_column<'a>(
    plan: &Plan,
    catalog: &dyn TableResolver<'a>,
    node: NodeRef,
) -> Result<Option<(&'a dyn TableStorage, u32, usize)>> {
    let Some(logical::Aggregate { input, index: produced, groups, aggregates }) =
        (plan.node(node)).downcast_ref::<logical::Aggregate>().copied()
    else {
        return Ok(None);
    };
    if !plan.expr_list(aggregates).is_empty() {
        return Ok(None);
    }
    let [group] = plan.expr_list(groups) else { return Ok(None) };
    let Some(&ColumnExpr { binding }) = plan.expr_as::<ColumnExpr>(*group) else {
        return Ok(None);
    };
    let Some((table, index, columns)) = whole_table(plan, catalog, input)? else {
        return Ok(None);
    };
    Ok(stored_column(plan, table, index, columns, binding).map(|column| (table, produced, column)))
}

/// A filter over a stored table whose rows the file can count without reading any of them.
///
/// The shape is one equality or inequality against a constant, over a column the file wrote a
/// frequency synopsis for. That synopsis is the leading distinct values of the column with an exact
/// count each and a bound on every value it left out, so which values the predicate keeps and how
/// many rows hold them are both already known for the values it lists, and the whole of
/// `WHERE AdvEngineID <> 0` is a walk over fourteen entries rather than a million.
///
/// A complete synopsis can give the row count for a filter. Grouped output still reads rows.
///
/// An incomplete one still answers when the constant is one of the values it lists. The rows that
/// equal it are its exact count, and the rows that differ from it are every row that is neither
/// null nor equal to it. That is the case that matters, because the synopsis keeps only the two
/// leading values of a column it saw whole, so `AdvEngineID <> 0` never had a complete list to walk.
struct CertainFilter {
    /// The leading values of the column the predicate names, with their exact row counts.
    entries: Vec<(Value, u64)>,
    /// How many rows any value outside `entries` can hold, and zero when there are none.
    omitted_max: u64,
    /// The constant the predicate compares against, never null.
    against: Value,
    /// Whether the predicate keeps the rows that differ rather than the ones that match.
    differs: bool,
    /// Every row of the table.
    rows: u64,
    /// The null rows of the column, when the file counted them.
    nulls: Option<u64>,
}

impl CertainFilter {
    /// How many rows the predicate keeps, or `None` if any entry cannot be decided.
    ///
    /// A listed constant needs only its own count. Anything else needs the complete list, since a
    /// value the synopsis left out is a value whose rows are missing from the sum, and a row count
    /// that is quietly short is worse than no row count at all.
    fn rows(&self) -> Option<u64> {
        if let Some((_, count)) = self.entries.iter().find(|(value, _)| value == &self.against) {
            if !self.differs {
                return Some(*count);
            }
            return self.rows.checked_sub(self.nulls?)?.checked_sub(*count);
        }
        if self.omitted_max != 0 {
            return None;
        }
        let mut kept = 0_u64;
        for (value, count) in &self.entries {
            if self.keeps(value)? {
                kept = kept.checked_add(*count)?;
            }
        }
        Some(kept)
    }

    /// Whether the predicate keeps the rows holding one value.
    ///
    /// `Value`'s `PartialEq` is Rust equality rather than SQL equality, and it says so, so leaning on
    /// it here needs an argument. The two places they differ are nulls, which it calls equal and SQL
    /// calls unknown, and NaNs, which it calls equal and SQL does not. Neither can arrive: a null is
    /// answered above without being compared, a null constant is turned away when the filter is
    /// recognised, and a float column never has a synopsis at all. What is left is integers, dates,
    /// timestamps and strings of one declared type, and for those two the two equalities are the same
    /// relation.
    fn keeps(&self, value: &Value) -> Option<bool> {
        // A null row answers unknown to both comparisons and a filter keeps neither, which is the one
        // thing a count over the entries would get wrong if it just compared.
        if value.is_null() {
            return Some(false);
        }
        if value.logical_type() != self.against.logical_type() {
            return None;
        }
        Some((value == &self.against) != self.differs)
    }
}

/// The filter above a stored table that [`CertainFilter`] can answer, if this node is one.
fn certain_filter(
    plan: &Plan,
    catalog: &dyn TableResolver<'_>,
    node: NodeRef,
) -> Result<Option<CertainFilter>> {
    let Some(logical::Filter { input, predicate }) =
        (plan.node(node)).downcast_ref::<logical::Filter>().copied()
    else {
        return Ok(None);
    };
    let Some((table, index, columns)) = whole_table(plan, catalog, input)? else {
        return Ok(None);
    };
    let Some(&CompareExpr { op, left, right }) = plan.expr_as::<CompareExpr>(predicate) else {
        return Ok(None);
    };
    let differs = match op {
        CompareOp::Equal => false,
        CompareOp::NotEqual => true,
        _ => return Ok(None),
    };
    // Written either way round is the same question, since neither side depends on the other.
    let (binding, constant) = if let (Some(col), Some(val)) =
        (plan.expr_as::<ColumnExpr>(left), plan.expr_as::<ConstantExpr>(right))
    {
        (col.binding, val.value)
    } else if let (Some(val), Some(col)) =
        (plan.expr_as::<ConstantExpr>(left), plan.expr_as::<ColumnExpr>(right))
    {
        (col.binding, val.value)
    } else {
        return Ok(None);
    };
    let against = plan.value(constant).clone();
    // A null constant makes the comparison unknown for every row whatever the column holds, so the
    // answer is no rows and it is not worth a shape of its own. The operator says so already.
    if against.is_null() {
        return Ok(None);
    }
    let Some(column) = stored_column(plan, table, index, columns, binding) else {
        return Ok(None);
    };
    let Some(table_rows) = catalog.row_access(table) else { return Ok(None) };
    let Some(prefix) = table_rows.frequency_prefix(column)? else { return Ok(None) };
    let (entries, omitted_max) = (prefix.entries, prefix.omitted_max);
    let rows = table_rows.len() as u64;
    let nulls = table_rows.null_count(column)?;
    Ok(Some(CertainFilter { entries, omitted_max, against, differs, rows, nulls }))
}

/// A catalog ceiling for a scan through operators that can only keep or remove rows. Joins and
/// expanding operators have no ceiling here, so their counts retain the general spilling table.
///
/// # Errors
/// Returns storage errors when obtaining exact row counts.
pub fn count_scan_bound(
    plan: &Plan,
    catalog: &dyn TableResolver<'_>,
    node: NodeRef,
) -> Result<Option<u64>> {
    {
        let matched_relation = plan.node(node);

        if matched_relation.catalog_scan().is_some() {
            known_rows(plan, catalog, node)
        } else if let Some((input,)) = matched_relation
            .downcast_ref::<logical::Filter>()
            .copied()
            .map(|logical::Filter { input, .. }| (input,))
            .or_else(|| {
                matched_relation
                    .downcast_ref::<logical::Project>()
                    .copied()
                    .map(|logical::Project { input, .. }| (input,))
            })
        {
            count_scan_bound(plan, catalog, input)
        } else {
            Ok(None)
        }
    }
}

/// How many rows a node produces, when that can be known without producing them.
///
/// A `TableScan` knows because the file wrote down its row count. A grouping with no aggregates knows when
/// the file knows how many distinct values the grouping column has, which for a string column of
/// this format it does exactly, because the dictionary holds every distinct value once and holds
/// nothing else. That is the difference between reading the answer and building a hash table with a
/// hundred thousand rows in it.
///
/// A filter knows when it is one comparison against a constant over a column with a complete
/// frequency synopsis, because then the file already holds how many rows every value has and the
/// predicate only has to pick which of them count.
///
/// `None` means go and count them.
fn known_rows(plan: &Plan, catalog: &dyn TableResolver<'_>, node: NodeRef) -> Result<Option<u64>> {
    if let Some((table, _, _)) = whole_table(plan, catalog, node)? {
        return Ok(catalog.row_access(table).map(|r| r.len() as u64));
    }
    if let Some(filter) = certain_filter(plan, catalog, node)? {
        return Ok(filter.rows());
    }
    let Some((table, _, column)) = grouped_column(plan, catalog, node)? else { return Ok(None) };
    let Some(table_rows) = catalog.row_access(table) else { return Ok(None) };
    let Some(distinct) = table_rows.distinct_values(column)? else { return Ok(None) };
    // A grouping puts every null in a group of its own and a distinct count does not count it, so a
    // column with a null in it has one group more than it has distinct values. Both numbers are
    // exact, so adding them is exact too, and a file that answers the second answers the first.
    let Some(nulls) = table_rows.null_count(column)? else { return Ok(None) };
    Ok(Some(distinct.saturating_add(u64::from(nulls > 0))))
}

/// Every aggregate of a whole table aggregation, answered from the statistics of the table.
///
/// `None` the moment one of them cannot be, because a query that reads the rows for one aggregate
/// may as well read them for all of them. What is answerable here is deliberately small and exact.
/// A count is a number the table wrote down, a distinct count is the size of a dictionary that holds
/// every distinct value once, the extremes of a string column are the two ends of the order written
/// beside that dictionary, and the extremes and the total of an integer column are the per chunk or
/// per stripe ranges added up. None of these is a sketch and none of them is a bound that is allowed
/// to be wide, so none of them can be off by one.
///
/// A table in memory answers the counts, the extremes and the total out of the zone map it builds as
/// each chunk arrives, and a Cask file answers all of those and the two that need a persisted
/// synopsis. Neither path decides anything here: the question goes to `Rows` and a table that cannot
/// answer it says so, which is what sends the query off to read the rows.
///
/// The one thing this does not do is decide differently from the operators. A sum and an average
/// finish through the state a grouped aggregation would have built, so the rounding, the overflow
/// and the answer for a column with no rows in it are the operator's rather than a second opinion.
pub(super) fn stored_summary(
    plan: &Plan,
    catalog: &dyn TableResolver<'_>,
    input: NodeRef,
    groups: Slice,
    aggregates: Slice,
) -> Result<Option<Vec<Value>>> {
    if !plan.expr_list(groups).is_empty() || plan.expr_list(aggregates).is_empty() {
        return Ok(None);
    }
    let below = whole_table(plan, catalog, input)?;
    let access = below.and_then(|(table, _, _)| catalog.row_access(table));
    let calls = plan.expr_list(aggregates);
    let mut values = Vec::with_capacity(calls.len());
    // The storage API returns a pair for MIN/MAX and a total with its count
    // for SUM/AVG. Keep each pair only for sibling calls on this same input.
    let mut totals = std::collections::BTreeMap::<usize, (i128, u64)>::new();
    let mut ranges = std::collections::BTreeMap::new();
    for &aggregate in calls {
        let Some(&AggregateExpr { name, args, distinct, filter: None }) =
            plan.expr_as::<AggregateExpr>(aggregate)
        else {
            return Ok(None);
        };
        let call = plan.string(name);
        let args = plan.expr_list(args);
        // `COUNT(DISTINCT c)` that the distinct rewrite left where it was, which is the one column
        // `BIGINT` shape `brew-optimizer`'s `already_cheap` hands to the operator's inline integer state
        // rather than staging into a grouping. It never becomes the grouping the arm further down
        // reads, so without this the column type most likely to be a key is the one type a whole
        // table distinct count cannot be answered for.
        if distinct {
            if call != "count" {
                return Ok(None);
            }
            let [only] = args else { return Ok(None) };
            let Some(&ColumnExpr { binding }) = plan.expr_as::<ColumnExpr>(*only) else {
                return Ok(None);
            };
            let Some((table, index, columns)) = below else { return Ok(None) };
            let Some(column) = stored_column(plan, table, index, columns, binding) else {
                return Ok(None);
            };
            let Some(counted) =
                access.and_then(|r| r.distinct_values(column).transpose()).transpose()?
            else {
                return Ok(None);
            };
            values.push(count(counted)?);
            continue;
        }
        if call == "count_star" && args.is_empty() {
            let rows = match (below, access) {
                (_, Some(rows)) => rows.len() as u64,
                (Some(_), None) => return Ok(None),
                (None, _) => {
                    let Some(rows) = known_rows(plan, catalog, input)? else { return Ok(None) };
                    rows
                }
            };
            values.push(count(rows)?);
            continue;
        }
        let [only] = args else { return Ok(None) };
        let Some(&ColumnExpr { binding }) = plan.expr_as::<ColumnExpr>(*only) else {
            return Ok(None);
        };
        // Counting the one column a grouping produced is counting its distinct values, which is the
        // other half of how `COUNT(DISTINCT column)` is planned. The count drops the null group and
        // the distinct count never had it, so the two agree.
        if call == "count"
            && let Some((table, produced, column)) = grouped_column(plan, catalog, input)?
            && binding.table == produced
            && binding.column == 0
        {
            let Some(distinct) = catalog
                .row_access(table)
                .and_then(|r| r.distinct_values(column).transpose())
                .transpose()?
            else {
                return Ok(None);
            };
            values.push(count(distinct)?);
            continue;
        }
        let Some((table, index, columns)) = below else { return Ok(None) };
        let Some(column) = stored_column(plan, table, index, columns, binding) else {
            return Ok(None);
        };
        let Some(table_rows) = access else { return Ok(None) };
        match call {
            // Counting a column is counting the rows that are not null, and both of those numbers
            // are written down.
            "count" => {
                // The shared aggregate rewrite implements AVG as SUM and COUNT.
                let non_nulls = if let Some(&(_, rows)) = totals.get(&column) {
                    rows
                } else {
                    let Some(nulls) = table_rows.null_count(column)? else { return Ok(None) };
                    table_rows.len() as u64 - nulls
                };
                values.push(count(non_nulls)?);
            }
            "min" | "max" => {
                let smallest = call == "min";
                let value = if let Some(value) = ranges.remove(&(column, smallest)) {
                    value
                } else {
                    let Some(field) = table.schema().get(column) else { return Ok(None) };
                    let Some((low, high)) = extremes(table_rows, column, &field.ty)? else {
                        return Ok(None);
                    };
                    let (value, other) = if smallest { (low, high) } else { (high, low) };
                    if calls.len() > 1 {
                        ranges.insert((column, !smallest), other);
                    }
                    value
                };
                let Some(value) = value else { return Ok(None) };
                values.push(value);
            }
            // Adding a column up is adding its stripe totals up, and dividing that by the rows that
            // went into it is the average. Both finish through the same state the operator would
            // have built, so a file that answers this cannot answer it differently.
            "sum" | "avg" => {
                let Some(field) = table.schema().get(column) else { return Ok(None) };
                if !field.ty.is_integer() {
                    return Ok(None);
                }
                let (total, rows) = if let Some(&sum) = totals.get(&column) {
                    sum
                } else {
                    let Some(sum) = table_rows.exact_sum(column)? else { return Ok(None) };
                    if calls.len() > 1 {
                        totals.insert(column, sum);
                    }
                    sum
                };
                let returns = plan.expr_type(aggregate);
                let state = if call == "sum" {
                    Accumulator::exact_sum(total, rows > 0, returns)
                } else {
                    let Ok(seen) = i64::try_from(rows) else { return Ok(None) };
                    Accumulator::exact_avg(total, seen, returns)
                };
                values.push(state.finish()?);
            }
            _ => return Ok(None),
        }
    }
    Ok(Some(values))
}

/// One end of a stored column, from the two places a file keeps one.
///
/// The dictionary is asked first, because a string column keeps its values in sorted order and the
/// two ends of that order are the answer with nothing to walk and nothing to convert. Everything
/// else comes from the stripe ranges, which are only an answer when every stripe wrote ends it had
/// really looked at rather than ends it was allowed to widen.
fn extremes(
    rows: &dyn RowAccess,
    column: usize,
    ty: &LogicalType,
) -> Result<Option<(Option<Value>, Option<Value>)>> {
    if let Some((low, high)) = rows.text_extremes(column)? {
        return Ok(Some((Some(low), Some(high))));
    }
    let Some((low, high)) = rows.exact_extremes(column)? else { return Ok(None) };
    Ok(Some((low.into_value(ty), high.into_value(ty))))
}

/// A row count as the BIGINT every count aggregate produces.
fn count(rows: u64) -> Result<Value> {
    Ok(Value::BigInt(
        i64::try_from(rows).map_err(|_| Error::internal("a stored row count exceeds BIGINT"))?,
    ))
}
