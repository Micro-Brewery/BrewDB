//! The logical LimitPercent operator.

use crate::operators::logical_operator::LogicalOperator;
use crate::plan::print::{write_bound, write_expr};
use crate::plan::{Bound, NodeRef, Share};
use brew_common::{Error, Result};

/// A limit written as a share of the input rather than as a row count.
///
/// `LIMIT 30 PERCENT` over ten rows is three rows, and it is a node of its own rather than a
/// [`crate::plan::Limit`] with another field for three reasons. The share is of the whole input, so
/// this cannot emit anything until it has counted every row, where a plain limit hands each
/// chunk on as it arrives and stops the scan early. The rewrites that fire on a plain limit are
/// wrong here: a filter pushed under this one changes how many rows there are to take a share
/// of, and the sort underneath it cannot become a top n because the count is not known until
/// the sort has finished. And the pin builds a separate `Limit Percent` operator for it, which
/// is the same split one layer down.
///
/// A share the binder worked out is between nought and a hundred inclusive, checked while the
/// query is bound, because that is where the pin refuses `LIMIT 101 PERCENT` too. The offset is
/// applied after the share has been worked out, so `LIMIT 30 PERCENT OFFSET 2` over ten rows is
/// three rows starting at the third.
///
/// Both fields can be read off the rows instead of being a number written down here, for the
/// same reason a plain limit's count can. `LIMIT (SELECT 30)% OFFSET (SELECT 2)` holds two
/// numbers nobody has before the query runs, so each arrives as a column of the input and is
/// read off the first chunk. See [`Share`] and [`Bound`].
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct LimitPercent {
    /// The input.
    pub input: NodeRef,
    /// The share of the input to emit, from nought to a hundred.
    pub percent: Share,
    /// How many rows to skip first. Never [`Bound::All`], which is not an offset.
    pub offset: Bound,
}

impl LogicalOperator for LimitPercent {
    fn accept(&self, visitor: &mut dyn crate::operators::LogicalOperatorVisitor) {
        visitor.visit_limit_percent(self);
    }
    fn keyword(&self) -> &'static str {
        "LimitPercent"
    }
    fn arity(&self) -> usize {
        1
    }
    fn input(&self, position: usize) -> Option<NodeRef> {
        match position {
            0 => Some(self.input),
            _ => None,
        }
    }
    fn table_index(&self) -> Option<u32> {
        None
    }
    fn equals(&self, other: &dyn LogicalOperator) -> bool {
        other.downcast_ref::<Self>().is_some_and(|other| self == other)
    }
    fn replace_inputs(&mut self, inputs: &[NodeRef]) -> Result<()> {
        if inputs.len() != 1 {
            return Err(Error::internal("LimitPercent received an invalid input count"));
        }
        self.input = inputs[0];
        Ok(())
    }

    fn validate(&self, plan: &crate::plan::Plan, reference: NodeRef) -> Result<()> {
        let Self { percent, offset, .. } = *self;
        let fail = |what: &str| {
            Err(Error::internal(format!("node {reference}, which is a {}, {what}", self.keyword())))
        };

        for expr in percent.read().into_iter().chain(offset.read()) {
            plan.checked_expr(expr, reference)?;
        }
        // An offset must leave rows to return. A share that skipped every row would answer
        // nothing and say nothing about why.
        if offset == Bound::All {
            return fail("skips ALL rows, which is not an offset");
        }

        Ok(())
    }
    fn print(&self, plan: &crate::plan::Plan, out: &mut dyn std::fmt::Write) -> std::fmt::Result {
        let Self { percent, offset, .. } = *self;

        out.write_str(" ")?;
        match percent {
            Share::Percent(percent) => write!(out, "{percent}")?,
            Share::Read(expr) => write_expr(plan, out, expr)?,
        }
        out.write_str("% offset ")?;
        write_bound(plan, out, offset)
    }
    fn visit_expressions(
        &self,
        _plan: &crate::plan::Plan,
        visit: &mut dyn FnMut(crate::plan::ExprRef, crate::plan::ExpressionScope),
    ) {
        if let Some(expr) = self.percent.read() {
            visit(expr, crate::plan::ExpressionScope::Scalar);
        }
        if let Some(expr) = self.offset.read() {
            visit(expr, crate::plan::ExpressionScope::Scalar);
        }
    }
    fn rewrite_expressions(
        &mut self,
        plan: &mut crate::plan::Plan,
        rewrite: &mut dyn FnMut(
            &mut crate::plan::Plan,
            crate::plan::ExprRef,
        ) -> crate::plan::ExprRef,
    ) {
        self.percent = crate::plan::expressions::share(plan, self.percent, rewrite);
        self.offset = crate::plan::expressions::bound(plan, self.offset, rewrite);
    }
    fn output_columns(
        &self,
        plan: &crate::plan::Plan,
    ) -> Vec<(crate::plan::ColumnBinding, brew_common::LogicalType)> {
        let LimitPercent { input, .. } = *self;
        crate::plan::schema::outputs(plan, input)
    }
}
