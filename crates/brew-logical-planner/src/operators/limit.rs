//! The logical Limit operator.

use crate::operators::logical_operator::LogicalOperator;
use crate::plan::print::write_bound;
use crate::plan::{Bound, NodeRef};
use brew_common::{Error, Result};

/// A row count limit and an offset.
///
/// Both are a [`Bound`], which is a number when the query said one and a column of the input
/// when it wrote something the binder could not settle. See [`Bound`] for what puts the value
/// in that column and who reads it.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Limit {
    /// The input.
    pub input: NodeRef,
    /// How many rows to emit, or all of them.
    pub count: Bound,
    /// How many rows to skip first.
    pub offset: Bound,
}

impl LogicalOperator for Limit {
    fn accept(&self, visitor: &mut dyn crate::operators::LogicalOperatorVisitor) {
        visitor.visit_limit(self);
    }
    fn keyword(&self) -> &'static str {
        "Limit"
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
            return Err(Error::internal("Limit received an invalid input count"));
        }
        self.input = inputs[0];
        Ok(())
    }

    fn validate(&self, plan: &crate::plan::Plan, reference: NodeRef) -> Result<()> {
        let Self { count, offset, .. } = *self;
        let fail = |what: &str| {
            Err(Error::internal(format!("node {reference}, which is a {}, {what}", self.keyword())))
        };

        for bound in [count, offset] {
            if let Some(expr) = bound.read() {
                plan.checked_expr(expr, reference)?;
            }
        }
        // Not a bound the query could have written, and a limit that skipped every row
        // would be a silent wrong answer rather than a failure further down.
        if offset == Bound::All {
            return fail("skips ALL rows, which is not an offset");
        }

        Ok(())
    }
    fn print(&self, plan: &crate::plan::Plan, out: &mut dyn std::fmt::Write) -> std::fmt::Result {
        let Self { count, offset, .. } = *self;

        out.write_str(" ")?;
        write_bound(plan, out, count)?;
        out.write_str(" offset ")?;
        write_bound(plan, out, offset)
    }
    fn visit_expressions(
        &self,
        _plan: &crate::plan::Plan,
        visit: &mut dyn FnMut(crate::plan::ExprRef, crate::plan::ExpressionScope),
    ) {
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
        self.count = crate::plan::expressions::bound(plan, self.count, rewrite);
        self.offset = crate::plan::expressions::bound(plan, self.offset, rewrite);
    }
    fn output_columns(
        &self,
        plan: &crate::plan::Plan,
    ) -> Vec<(crate::plan::ColumnBinding, brew_common::LogicalType)> {
        let Limit { input, .. } = *self;
        crate::plan::schema::outputs(plan, input)
    }
    fn preserves_order(&self) -> bool {
        true
    }
}
