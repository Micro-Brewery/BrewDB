//! Ordering of a physical occurrence, derived from the current plan prefix.
//! Partition-local order, consecutive groups and arrival order give no global proof.

use crate::{
    Aggregate, Distinct, Filter, GroupingSets, LimitTies, OperatorContext, PhysicalOperator,
    Project, Sort, TopN, Window,
};
use brew_common::{Error, Result};
use brew_expr::{ColumnExpr, ExprAccess, SortKey};

enum OutputOrdering<'a> {
    Full(&'a Sort),
    TopN(&'a TopN),
    Unordered,
    Unknown,
}

impl<'a> OutputOrdering<'a> {
    fn of(node: &'a dyn PhysicalOperator) -> Self {
        // An extension normally inherits the binder's implicit guarantee for
        // unchanged WITH TIES. A hash exchange breaks even an explicit sort.
        #[cfg(test)]
        if node.downcast_ref::<crate::operators::exchange::HashExchange>().is_some() {
            return Self::Unordered;
        }
        if let Some(sort) = node.downcast_ref::<Sort>() {
            Self::Full(sort)
        } else if let Some(top) = node.downcast_ref::<TopN>() {
            Self::TopN(top)
        } else {
            Self::Unknown
        }
    }

    fn input(
        context: &'a OperatorContext<'_>,
        mut slot: usize,
        required: &mut [SortKey],
    ) -> Result<Self> {
        loop {
            let node = context.input(slot)?.node.as_ref();
            let input = if let Some(project) = node.downcast_ref::<Project>() {
                // Trace only the requested copies. A computed output, even one
                // resembling the sort expression, is a separate evaluation.
                let source = context.expressions.source()?;
                for key in required.iter_mut() {
                    let Some(column) = source.expression(key.expr).downcast_ref::<ColumnExpr>()
                    else {
                        return Ok(Self::Unordered);
                    };
                    let Some(expr) = project
                        .expression_for(column.binding)
                        .filter(|&expr| source.is_column(expr))
                    else {
                        return Ok(Self::Unordered);
                    };
                    key.expr = expr;
                }
                project.input
            } else if let Some(filter) = node.downcast_ref::<Filter>() {
                filter.input
            } else if let Some(distinct) = node.downcast_ref::<Distinct>() {
                // Only DISTINCT ON keeps the first rows serially.
                if distinct.exprs.is_empty() {
                    return Ok(Self::Unordered);
                }
                distinct.input
            } else if node.downcast_ref::<Window>().is_some()
                || node.downcast_ref::<Aggregate>().is_some()
                || node.downcast_ref::<GroupingSets>().is_some()
            {
                // Window order is internal to a partition. Consecutive groups
                // have no prescribed order relative to one another.
                return Ok(Self::Unordered);
            } else {
                return Ok(Self::of(node));
            };
            if input >= slot {
                return Err(Error::internal("physical input is absent or points forwards"));
            }
            slot = input;
        }
    }
}

fn same_keys(
    source: &dyn ExprAccess,
    left: impl ExactSizeIterator<Item = SortKey>,
    right: impl ExactSizeIterator<Item = SortKey>,
) -> bool {
    left.len() == right.len()
        && left.zip(right).all(|(a, b)| {
            a.descending == b.descending
                && a.nulls_first == b.nulls_first
                && source.same_expr(a.expr, b.expr)
        })
}

// Rewrites already propagate changes to inputs and expression roots.
// Check the rest of the order and which rows a bounded sort retains.
pub(super) fn ordering_changed(
    source: &dyn ExprAccess,
    before: &dyn PhysicalOperator,
    after: &dyn PhysicalOperator,
) -> Result<bool> {
    use OutputOrdering::{Full, TopN, Unknown};
    if let (Some(a), Some(b)) =
        (before.downcast_ref::<LimitTies>(), after.downcast_ref::<LimitTies>())
    {
        return Ok(a.count != b.count
            || a.offset != b.offset
            || !same_keys(source, a.effective_keys(source)?, b.effective_keys(source)?));
    }
    Ok(match (OutputOrdering::of(before), OutputOrdering::of(after)) {
        (Full(a), Full(b)) => {
            !same_keys(source, a.effective_keys(source)?, b.effective_keys(source)?)
        }
        (TopN(a), TopN(b)) => {
            a.count != b.count
                || a.offset != b.offset
                || !same_keys(source, a.effective_keys(source)?, b.effective_keys(source)?)
        }
        // Keeping a HashExchange still destroys global order, but does
        // not itself change the guarantee on a no-op rebuild.
        #[cfg(test)]
        (OutputOrdering::Unordered, OutputOrdering::Unordered) => false,
        (Unknown, Unknown) => false,
        _ => true,
    })
}

/// A matching TopN can still truncate the boundary group. Only an opaque
/// input can use the binder's original guarantee for an unchanged requirement.
pub(crate) fn satisfies_ties(context: &OperatorContext<'_>, ties: &LimitTies) -> Result<bool> {
    let source = context.expressions.source()?;
    let mut required: Vec<_> = ties.effective_keys(source)?.collect();
    // With a constant ORDER BY every row ties, regardless of any inner sort.
    if required.is_empty() {
        return Ok(context.original().is_none_or(|old| {
            old.downcast_ref::<LimitTies>().is_some_and(|old| old.keys.len == 0)
        }));
    }
    Ok(match OutputOrdering::input(context, ties.input, &mut required)? {
        OutputOrdering::Full(sort) => {
            same_keys(source, sort.effective_keys(source)?, required.into_iter())
        }
        OutputOrdering::TopN(_) | OutputOrdering::Unordered => false,
        OutputOrdering::Unknown => {
            // A bound subquery can hide the sort. Compare in the consumer's
            // original scope, before translating through any projections.
            let original = source.sort_key_list(ties.keys);
            !context.inputs_changed(ties.inputs())
                && same_keys(source, original.iter().copied(), ties.effective_keys(source)?)
                && match context.original() {
                    None => true,
                    Some(old) => {
                        let Some(old) = old.downcast_ref::<LimitTies>() else {
                            return Ok(false);
                        };
                        same_keys(source, old.effective_keys(source)?, original.iter().copied())
                    }
                }
        }
    })
}
