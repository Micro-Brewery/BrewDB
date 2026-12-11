//! The logical LimitTies operator.

use crate::operators::logical_operator::LogicalOperator;
use crate::plan::print::{write_bound, write_sort_keys};
use crate::plan::{Bound, NodeRef, Slice};
use brew_common::{Error, Result};

/// A row count limit over sorted rows that also emits the rows after the last one that tie with
/// it, which is `FETCH FIRST n ROWS WITH TIES`. Two rows tie when they agree on every key, and
/// a null agrees with a null.
///
/// A node of its own rather than a [`crate::plan::Limit`] with another field, because the rewrites
/// that fire on a plain limit are wrong here. The sort under it cannot become a top n, which
/// would cut the ties off, and a filter pushed under it changes which rows tie. The keys are
/// the keys of the sort under it, over the same columns.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct LimitTies {
    /// The input, which is in the order of the keys.
    pub input: NodeRef,
    /// The keys the input is sorted on, into the sort key pool.
    pub keys: Slice,
    /// How many rows to emit before the ties.
    pub count: Bound,
    /// How many rows to skip first.
    pub offset: Bound,
}

impl LogicalOperator for LimitTies {
    fn accept(&self, visitor: &mut dyn crate::operators::LogicalOperatorVisitor) {
        visitor.visit_limit_ties(self);
    }
    fn keyword(&self) -> &'static str {
        "LimitTies"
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
            return Err(Error::internal("LimitTies received an invalid input count"));
        }
        self.input = inputs[0];
        Ok(())
    }

    fn validate(&self, plan: &crate::plan::Plan, reference: NodeRef) -> Result<()> {
        let Self { keys, count, offset, .. } = *self;
        let fail = |what: &str| {
            Err(Error::internal(format!("node {reference}, which is a {}, {what}", self.keyword())))
        };

        let end = keys.start as usize + keys.len as usize;
        if end > plan.sort_key_count() {
            return fail("names a sort key run that is not in the pool");
        }
        for key in plan.sort_key_list(keys) {
            plan.checked_expr(key.expr, reference)?;
        }
        for expr in [count.read(), offset.read()].into_iter().flatten() {
            plan.checked_expr(expr, reference)?;
        }
        // Ties are the rows after the last one counted, so there has to be a count, and
        // the offset is the same rule as for a plain limit.
        if count == Bound::All || offset == Bound::All {
            return fail("has no count or skips ALL rows, which is not a limit with ties");
        }

        Ok(())
    }
    fn print(&self, plan: &crate::plan::Plan, out: &mut dyn std::fmt::Write) -> std::fmt::Result {
        let Self { keys, count, offset, .. } = *self;

        out.write_char(' ')?;
        write_sort_keys(plan, out, keys)?;
        out.write_str(" count ")?;
        write_bound(plan, out, count)?;
        out.write_str(" offset ")?;
        write_bound(plan, out, offset)
    }
    fn visit_expressions(
        &self,
        plan: &crate::plan::Plan,
        visit: &mut dyn FnMut(crate::plan::ExprRef, crate::plan::ExpressionScope),
    ) {
        for key in plan.sort_key_list(self.keys) {
            visit(key.expr, crate::plan::ExpressionScope::Scalar);
        }
        if let Some(expr) = self.count.read() {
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
        self.keys = crate::plan::expressions::keys(plan, self.keys, rewrite);
        self.count = crate::plan::expressions::bound(plan, self.count, rewrite);
        self.offset = crate::plan::expressions::bound(plan, self.offset, rewrite);
    }
    fn output_columns(
        &self,
        plan: &crate::plan::Plan,
    ) -> Vec<(crate::plan::ColumnBinding, brew_common::LogicalType)> {
        let LimitTies { input, .. } = *self;
        crate::plan::schema::outputs(plan, input)
    }
}
