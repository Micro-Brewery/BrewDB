//! Ordering of a physical occurrence, derived from the current plan prefix.
//! Partition-local order, consecutive groups and arrival order give no global proof.

use crate::{Distinct, OperatorContext, PhysicalOperator, Sort, TopN};
use brew_common::{Error, Result};
use brew_expr::{ExprAccess, SortKey};

enum OutputOrdering<'a> {
    Full(&'a Sort),
    TopN(&'a TopN),
    Unordered,
    Unknown,
}

impl<'a> OutputOrdering<'a> {
    fn of(node: &'a dyn PhysicalOperator) -> Self {
        if let Some(sort) = node.downcast_ref::<Sort>() {
            Self::Full(sort)
        } else if let Some(top) = node.downcast_ref::<TopN>() {
            Self::TopN(top)
        } else {
            Self::Unknown
        }
    }

    fn input(context: &'a OperatorContext<'_>, mut slot: usize) -> Result<Self> {
        loop {
            let node = context.input(slot)?.node.as_ref();
            // DISTINCT ON keeps the first rows serially. A whole-row
            // Distinct can combine worker-local rows in a different order.
            let Some(distinct) = node.downcast_ref::<Distinct>() else {
                return Ok(Self::of(node));
            };
            if distinct.exprs.is_empty() {
                return Ok(Self::Unordered);
            }
            if distinct.input >= slot {
                return Err(Error::internal("physical input is absent or points forwards"));
            }
            slot = distinct.input;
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

// Rewrites already propagate changes to inputs and expression identities.
// Check the rest of the order and which rows a bounded sort retains.
pub(super) fn ordering_changed(
    source: &dyn ExprAccess,
    before: &dyn PhysicalOperator,
    after: &dyn PhysicalOperator,
) -> Result<bool> {
    use OutputOrdering::{Full, TopN, Unknown};
    Ok(match (OutputOrdering::of(before), OutputOrdering::of(after)) {
        (Full(a), Full(b)) => {
            !same_keys(source, a.effective_keys(source)?, b.effective_keys(source)?)
        }
        (TopN(a), TopN(b)) => {
            a.count != b.count
                || a.offset != b.offset
                || !same_keys(source, a.effective_keys(source)?, b.effective_keys(source)?)
        }
        (Unknown, Unknown) => false,
        _ => true,
    })
}

/// A matching TopN can still truncate the boundary group. Only an opaque
/// input can use the binder's original guarantee for an unchanged requirement.
pub(crate) fn satisfies_ties(
    context: &OperatorContext<'_>,
    input: usize,
    required: impl ExactSizeIterator<Item = SortKey>,
    unchanged: bool,
) -> Result<bool> {
    Ok(match OutputOrdering::input(context, input)? {
        OutputOrdering::Full(sort) => {
            let source = context.expressions.source()?;
            same_keys(source, sort.effective_keys(source)?, required)
        }
        OutputOrdering::TopN(_) | OutputOrdering::Unordered => required.len() == 0 && unchanged,
        OutputOrdering::Unknown => unchanged,
    })
}
