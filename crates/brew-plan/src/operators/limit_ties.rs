//! The logical LimitTies operator.

use crate::operator::LogicalOperator;
use crate::{Bound, NodeRef, Slice};
use brew_common::{Error, Result};

/// A row count limit over sorted rows that also emits the rows after the last one that tie with
/// it, which is `FETCH FIRST n ROWS WITH TIES`. Two rows tie when they agree on every key, and
/// a null agrees with a null.
///
/// A node of its own rather than a [`crate::operators::Limit`] with another field, because the rewrites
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

    fn validate(&self, plan: &crate::Plan, reference: NodeRef) -> Result<()> {
        plan.validate_limit_ties(self, reference)
    }
    fn format_arguments(
        &self,
        plan: &crate::Plan,
        out: &mut dyn std::fmt::Write,
    ) -> std::fmt::Result {
        crate::print::operators::limit_ties(plan, out, self)
    }
    fn visit_expressions(
        &self,
        plan: &crate::Plan,
        visit: &mut dyn FnMut(crate::ExprRef, crate::ExpressionScope),
    ) {
        for key in plan.sort_key_list(self.keys) {
            visit(key.expr, crate::ExpressionScope::Scalar);
        }
        if let Some(expr) = self.count.read() {
            visit(expr, crate::ExpressionScope::Scalar);
        }
        if let Some(expr) = self.offset.read() {
            visit(expr, crate::ExpressionScope::Scalar);
        }
    }
    fn rewrite_expressions(
        &mut self,
        plan: &mut crate::Plan,
        rewrite: &mut dyn FnMut(&mut crate::Plan, crate::ExprRef) -> crate::ExprRef,
    ) {
        self.keys = crate::expressions::keys(plan, self.keys, rewrite);
        self.count = crate::expressions::bound(plan, self.count, rewrite);
        self.offset = crate::expressions::bound(plan, self.offset, rewrite);
    }
    fn output_columns(
        &self,
        plan: &crate::Plan,
    ) -> Vec<(crate::ColumnBinding, brew_common::LogicalType)> {
        let LimitTies { input, .. } = *self;
        crate::schema::outputs(plan, input)
    }
}
